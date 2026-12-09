"""Transactional event ingestion, outbox, and inbox operations."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable
from uuid import UUID, uuid4

from sqlalchemy import func, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from atlas.domain import ChangeEvent, EventEnvelope, TelemetryEvent
from atlas.persistence.models import (
    EventRecord,
    InboxRecord,
    OutboxRecord,
    ServiceDependencyRecord,
    ServiceRecord,
    utc_now,
)
from atlas.topology import DEPENDENCIES, SERVICES


class EventConflictError(ValueError):
    """An event ID was reused with different validated content."""


class UnknownServiceError(ValueError):
    """An envelope refers to a service not present in the service catalog."""


@dataclass(frozen=True)
class IngestOutcome:
    event_id: UUID
    duplicate: bool


@dataclass(frozen=True)
class ClaimedOutboxMessage:
    event_id: UUID
    topic: str
    key: bytes
    value: bytes
    lease_token: UUID
    trace_context: dict[str, str] | None = None


def canonical_event_json(event: EventEnvelope) -> str:
    return json.dumps(event.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))


def event_digest(event: EventEnvelope) -> str:
    return hashlib.sha256(canonical_event_json(event).encode("utf-8")).hexdigest()


def _event_service_id(event: EventEnvelope) -> str | None:
    if event.service_id is not None:
        return event.service_id
    if isinstance(event.payload, (TelemetryEvent, ChangeEvent)) or hasattr(event.payload, "service_id"):
        raise UnknownServiceError(f"{event.event_type.value} envelopes require service_id")
    return None


def event_record(event: EventEnvelope) -> EventRecord:
    telemetry = event.payload if isinstance(event.payload, TelemetryEvent) else None
    return EventRecord(
        event_id=event.event_id,
        event_type=event.event_type.value,
        schema_version=event.schema_version,
        occurred_at=event.occurred_at,
        producer=event.producer,
        environment_id=event.environment_id,
        service_id=_event_service_id(event),
        correlation_id=event.correlation_id,
        causation_id=event.causation_id,
        telemetry_metric_name=telemetry.metric_name if telemetry else None,
        telemetry_value=telemetry.value if telemetry else None,
        payload_json=event.payload.model_dump(mode="json"),
        content_sha256=event_digest(event),
    )


def envelope_from_record(record: EventRecord) -> EventEnvelope:
    return EventEnvelope.model_validate(
        {
            "event_id": record.event_id,
            "event_type": record.event_type,
            "schema_version": record.schema_version,
            "occurred_at": record.occurred_at,
            "producer": record.producer,
            "environment_id": record.environment_id,
            "service_id": record.service_id,
            "correlation_id": record.correlation_id,
            "causation_id": record.causation_id,
            "payload": record.payload_json,
        }
    )


def _validate_services(session: Session, events: list[EventEnvelope]) -> None:
    service_ids = {_event_service_id(event) for event in events}
    service_ids.discard(None)
    if not service_ids:
        return
    known = set(
        session.scalars(select(ServiceRecord.service_id).where(ServiceRecord.service_id.in_(service_ids)))
    )
    unknown = service_ids - known
    if unknown:
        raise UnknownServiceError(f"unknown service_id values: {', '.join(sorted(unknown))}")


def ingest_events(
    session: Session, events: list[EventEnvelope], *, topic: str,
    trace_context: dict[str, str] | None = None,
) -> list[IngestOutcome]:
    """Persist events and outbox rows atomically for a single or batch request."""

    if not events:
        return []
    outcomes: list[IngestOutcome] = []
    with session.begin():
        _validate_services(session, events)
        for event in events:
            digest = event_digest(event)
            existing = session.get(EventRecord, event.event_id)
            if existing is not None:
                if existing.content_sha256 != digest:
                    raise EventConflictError(
                        f"event_id {event.event_id} already exists with different content"
                    )
                if session.get(OutboxRecord, event.event_id) is None:
                    try:
                        with session.begin_nested():
                            session.add(
                                OutboxRecord(
                                    event_id=event.event_id,
                                    topic=topic,
                                    message_key=event.service_id or str(event.event_id),
                                    status="pending",
                                    attempts=0,
                                    available_at=utc_now(),
                                    trace_context_json=trace_context,
                                )
                            )
                            session.flush()
                    except IntegrityError:
                        if session.get(OutboxRecord, event.event_id) is None:
                            raise
                outcomes.append(IngestOutcome(event.event_id, duplicate=True))
                continue

            try:
                # A savepoint makes concurrent duplicate submissions idempotent
                # without poisoning the whole batch transaction on a unique race.
                with session.begin_nested():
                    row = event_record(event)
                    session.add(row)
                    session.flush()
                    session.add(
                        OutboxRecord(
                            event_id=event.event_id,
                            topic=topic,
                            message_key=event.service_id or str(event.event_id),
                            status="pending",
                            attempts=0,
                            available_at=utc_now(),
                            trace_context_json=trace_context,
                        )
                    )
                    session.flush()
                outcomes.append(IngestOutcome(event.event_id, duplicate=False))
            except IntegrityError:
                existing = session.get(EventRecord, event.event_id)
                if existing is None:
                    raise
                if existing.content_sha256 != digest:
                    raise EventConflictError(
                        f"event_id {event.event_id} already exists with different content"
                    )
                outcomes.append(IngestOutcome(event.event_id, duplicate=True))
    return outcomes


def get_event(session: Session, event_id: UUID) -> EventEnvelope | None:
    record = session.get(EventRecord, event_id)
    return envelope_from_record(record) if record else None


def persist_consumed_event(
    session: Session,
    event: EventEnvelope,
    *,
    consumer_name: str,
    source_topic: str,
    source_partition: int,
    source_offset: int,
    on_new_delivery: Callable[[Session, EventEnvelope], None] | None = None,
) -> bool:
    """Store the canonical event if new and atomically record its inbox key.

    Returns ``True`` when this consumer first processed the event and ``False``
    for a duplicate delivery.
    """

    with session.begin():
        _validate_services(session, [event])
        digest = event_digest(event)
        record = session.get(EventRecord, event.event_id)
        if record is None:
            record = event_record(event)
            session.add(record)
            session.flush()
        elif record.content_sha256 != digest:
            raise EventConflictError(
                f"event_id {event.event_id} already exists with different content"
            )

        inbox_key = (consumer_name, event.event_id)
        existing = session.get(InboxRecord, inbox_key)
        if existing is not None:
            return False
        try:
            with session.begin_nested():
                session.add(
                    InboxRecord(
                        consumer_name=consumer_name,
                        event_id=event.event_id,
                        source_topic=source_topic,
                        source_partition=source_partition,
                        source_offset=source_offset,
                    )
                )
                session.flush()
        except IntegrityError:
            # A concurrent copy of the same event may have won the unique key.
            existing = session.get(InboxRecord, inbox_key)
            if existing is not None:
                return False
            raise
        record.first_consumed_at = utc_now()
        if on_new_delivery is not None:
            on_new_delivery(session, event)
    return True


def claim_outbox(
    session: Session,
    *,
    batch_size: int,
    lease_seconds: int,
    now: datetime | None = None,
) -> list[ClaimedOutboxMessage]:
    """Lease due rows in a short transaction, then return immutable messages."""

    now = now or utc_now()
    token = uuid4()
    claimed: list[ClaimedOutboxMessage] = []
    with session.begin():
        rows = session.execute(
            select(OutboxRecord, EventRecord)
            .join(EventRecord, OutboxRecord.event_id == EventRecord.event_id)
            .where(
                OutboxRecord.status.in_(("pending", "leased")),
                OutboxRecord.available_at <= now,
                (OutboxRecord.lease_until.is_(None) | (OutboxRecord.lease_until <= now)),
            )
            .order_by(OutboxRecord.created_at, OutboxRecord.event_id)
            .limit(batch_size)
            .with_for_update(skip_locked=True)
        ).all()
        for outbox, event in rows:
            outbox.status = "leased"
            outbox.lease_token = token
            outbox.lease_until = now + timedelta(seconds=lease_seconds)
            envelope = envelope_from_record(event)
            claimed.append(
                ClaimedOutboxMessage(
                    event_id=outbox.event_id,
                    topic=outbox.topic,
                    key=outbox.message_key.encode("utf-8"),
                    value=envelope.model_dump_json().encode("utf-8"),
                    lease_token=token,
                    trace_context=outbox.trace_context_json,
                )
            )
    return claimed


def mark_outbox_published(
    session: Session, *, event_id: UUID, lease_token: UUID, now: datetime | None = None
) -> bool:
    now = now or utc_now()
    with session.begin():
        row = session.get(OutboxRecord, event_id)
        if row is None or row.status != "leased" or row.lease_token != lease_token:
            return False
        row.status = "published"
        row.published_at = now
        row.attempts += 1
        row.lease_until = None
        row.lease_token = None
        row.last_error = None
    return True


def mark_outbox_failed(
    session: Session,
    *,
    event_id: UUID,
    lease_token: UUID,
    error: str,
    max_attempts: int,
    base_backoff_seconds: float = 1.0,
    max_backoff_seconds: float = 60.0,
    now: datetime | None = None,
) -> str | None:
    now = now or utc_now()
    with session.begin():
        row = session.get(OutboxRecord, event_id)
        if row is None or row.status != "leased" or row.lease_token != lease_token:
            return None
        next_attempt = row.attempts + 1
        row.attempts = next_attempt
        row.last_error = error[:1000]
        row.lease_until = None
        row.lease_token = None
        if next_attempt >= max_attempts:
            row.status = "blocked"
        else:
            row.status = "pending"
            delay = min(base_backoff_seconds * (2 ** (next_attempt - 1)), max_backoff_seconds)
            row.available_at = now + timedelta(seconds=delay)
        status = row.status
    return status


def requeue_blocked_outbox(session: Session, event_id: UUID | None = None) -> int:
    """Make blocked rows eligible for another bounded publication attempt group."""

    with session.begin():
        statement = update(OutboxRecord).where(OutboxRecord.status == "blocked")
        if event_id is not None:
            statement = statement.where(OutboxRecord.event_id == event_id)
        result = session.execute(
            statement.values(
                status="pending",
                attempts=0,
                available_at=utc_now(),
                lease_until=None,
                lease_token=None,
                last_error=None,
            )
        )
        return int(result.rowcount or 0)


def outbox_backlog(session: Session) -> tuple[int, int]:
    pending, blocked = session.execute(
        select(
            func.count().filter(OutboxRecord.status.in_(("pending", "leased"))),
            func.count().filter(OutboxRecord.status == "blocked"),
        )
    ).one()
    return int(pending or 0), int(blocked or 0)


def seed_service_catalog(session: Session) -> None:
    """Seed the simulator's stable service catalog for SQLite tests/dev tools."""

    with session.begin():
        for service in SERVICES:
            if session.get(ServiceRecord, service.service_id) is None:
                session.add(
                    ServiceRecord(
                        service_id=service.service_id,
                        display_name=service.display_name,
                        criticality=service.criticality,
                        owner_team=service.owner_team,
                    )
                )
        session.flush()
        for dependency in DEPENDENCIES:
            key = (dependency.service_id, dependency.depends_on_service_id)
            if session.get(ServiceDependencyRecord, key) is None:
                session.add(
                    ServiceDependencyRecord(
                        service_id=dependency.service_id,
                        depends_on_service_id=dependency.depends_on_service_id,
                        dependency_type=dependency.dependency_type,
                    )
                )


def ping_database(session: Session) -> None:
    session.execute(text("SELECT 1"))
