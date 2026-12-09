"""Deterministic rolling robust detector and incident grouping rules.

Detector inputs are normalized metric values and event time only. Simulator labels
remain confined to the offline evaluator.
"""
from __future__ import annotations

import hashlib
import json
import statistics
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from uuid import NAMESPACE_URL, UUID, uuid5

from sqlalchemy import select
from sqlalchemy.orm import Session

from atlas.domain import IncidentSeverity
from atlas.metrics import investigation_metrics
from atlas.telemetry import current_trace_context, traced
from opentelemetry import trace
from atlas.persistence.models import (
    AlertEventRecord, AlertRecord, DetectionResultRecord, EventRecord,
    IncidentAlertRecord, IncidentHistoryRecord, IncidentRecord,
    IncidentServiceRecord, ServiceDependencyRecord, ServiceRecord, utc_now,
)

DETECTOR_NAME = "rolling_median_mad"
DETECTOR_VERSION = "1.0"
WINDOW = timedelta(hours=1)
MIN_SAMPLES = 5
MAX_SAMPLES = 60
THRESHOLD = 6.0
RECOVERY_THRESHOLD = 3.0
PERSISTENCE_K = 2
PERSISTENCE_N = 3
CLEAR_WINDOWS = 3
STALE_AFTER = timedelta(seconds=90)
LATE_ALLOWANCE = timedelta(seconds=120)
CORRELATION_WINDOW = timedelta(minutes=5)
SCALE_FLOORS = {"availability_pct": .02, "cpu_pct": 1., "error_rate": .005,
                "latency_ms": 5., "queue_depth": 1., "request_rate": 2.}
HIGHER_IS_WORSE = {"availability_pct": False}
TRANSITIONS = {
    "OPEN": {"TRIAGED"}, "TRIAGED": {"INVESTIGATING", "REVIEW_REQUIRED"},
    "INVESTIGATING": {"REVIEW_REQUIRED"},
    "REVIEW_REQUIRED": {"INVESTIGATING", "MITIGATING"},
    "MITIGATING": {"VERIFYING", "REVIEW_REQUIRED"}, "VERIFYING": {"RESOLVED", "INVESTIGATING"},
    "RESOLVED": {"OPEN", "CLOSED"}, "CLOSED": set(),
}


class InvalidTransition(ValueError):
    pass


@dataclass(frozen=True)
class RobustStats:
    median: float
    mad: float
    score: float


def robust_stats(values: list[float], observed: float, metric: str) -> RobustStats:
    median = statistics.median(values)
    mad = statistics.median([abs(value - median) for value in values])
    scale = max(1.4826 * mad, SCALE_FLOORS[metric])
    direction = -1 if metric in HIGHER_IS_WORSE else 1
    return RobustStats(median, mad, max(0., direction * (observed - median) / scale))


def transition_incident(session: Session, incident_id: UUID, new_state: str, *,
                        actor: str, reason: str, occurred_at: datetime | None = None,
                        correlation_id: UUID | None = None) -> IncidentRecord:
    """Apply a checked state change and append its audit record in this transaction."""
    incident = session.get(IncidentRecord, incident_id)
    if incident is None:
        raise LookupError("incident not found")
    if new_state not in TRANSITIONS.get(incident.status, set()):
        raise InvalidTransition(f"transition {incident.status} -> {new_state} is not allowed")
    now = occurred_at or utc_now()
    previous = incident.status
    incident.status = new_state
    incident.last_updated_at = now
    trace.get_current_span().set_attribute("atlas.incident_id", str(incident.incident_id))
    session.add(IncidentHistoryRecord(
        history_id=uuid5(NAMESPACE_URL, f"atlas:history:{incident_id}:{previous}:{new_state}:{now.isoformat()}"),
        incident_id=incident_id, previous_state=previous, new_state=new_state,
        actor=actor, occurred_at=now, reason=reason, correlation_id=correlation_id,
    ))
    investigation_metrics.increment("atlas_incident_lifecycle_transitions_total")
    session.flush()
    return incident


def _type(session: Session, event: EventRecord, metric: str) -> str:
    # Causal change/deployment records are operational inputs; their scenario labels are ignored.
    causal = session.get(EventRecord, event.causation_id) if event.causation_id else None
    kind = causal.payload_json.get("change_kind") if causal else None
    if kind == "dependency_failure": return "dependency_failure"
    if kind == "resource_pressure": return "resource_saturation"
    if kind == "traffic_increase": return "traffic_spike"
    if kind == "queue_processing_failure": return "queue_backlog_failure"
    if causal and causal.event_type == "deployment": return "deployment_regression"
    if metric == "request_rate": return "traffic_spike"
    if metric == "queue_depth": return "queue_backlog_failure"
    if metric == "cpu_pct": return "resource_saturation"
    if metric == "availability_pct": return "dependency_failure"
    return "unknown"


def _severity(session: Session, service_id: str, metric: str, score: float) -> str:
    service = session.get(ServiceRecord, service_id)
    if service and service.criticality == "critical" and metric == "availability_pct":
        return IncidentSeverity.SEV1.value
    if service and service.criticality in {"critical", "high"} and score >= 10:
        return IncidentSeverity.SEV2.value
    if service and service.criticality == "low":
        return IncidentSeverity.SEV3.value
    return IncidentSeverity.SEV3.value if score >= 8 else IncidentSeverity.SEV4.value


def _related_services(session: Session, service_id: str) -> set[str]:
    rows = session.execute(select(ServiceDependencyRecord.service_id,
        ServiceDependencyRecord.depends_on_service_id)).all()
    related = {service_id}
    for caller, dependency in rows:
        if caller == service_id: related.add(dependency)
        if dependency == service_id: related.add(caller)
    return related


def _upsert_incident(session: Session, alert: AlertRecord, event: EventRecord, kind: str) -> None:
    now = event.occurred_at
    candidates = session.scalars(select(IncidentRecord).where(
        IncidentRecord.environment_id == event.environment_id,
        IncidentRecord.status.in_(("OPEN", "TRIAGED", "INVESTIGATING", "REVIEW_REQUIRED", "MITIGATING", "VERIFYING", "RESOLVED")),
        IncidentRecord.last_updated_at >= now - CORRELATION_WINDOW,
    ).order_by(IncidentRecord.first_observed_at.desc())).all()
    related_services = _related_services(session, event.service_id or "")
    incident = None
    rationale = "same environment, compatible signal, and dependency-related service within 5 minutes"
    for candidate in candidates:
        existing = set(session.scalars(select(IncidentServiceRecord.service_id).where(
            IncidentServiceRecord.incident_id == candidate.incident_id)))
        compatible = candidate.incident_type == kind or "unknown" in (candidate.incident_type, kind) or {candidate.incident_type, kind} <= {"traffic_spike", "resource_saturation", "queue_backlog_failure"}
        if compatible and existing.intersection(related_services):
            incident = candidate
            break
    if incident is None:
        incident_id = uuid5(NAMESPACE_URL, f"atlas:incident:{alert.alert_id}")
        incident = IncidentRecord(incident_id=incident_id, environment_id=event.environment_id,
            title=f"{kind.replace('_', ' ').title()} on {event.service_id}",
            summary=f"Anomaly detected in {alert.metric_name}: {alert.explanation}",
            incident_type=kind, severity=alert.severity_signal, status="OPEN",
            first_observed_at=now, last_updated_at=now, correlation_rationale="initial alert created incident",
            trace_context_json=current_trace_context())
        session.add(incident)
        session.flush()
        session.add(IncidentHistoryRecord(history_id=uuid5(NAMESPACE_URL, f"atlas:history:{incident_id}:OPEN"),
            incident_id=incident_id, previous_state=None, new_state="OPEN", actor="atlas-correlator",
            occurred_at=now, reason="Incident created from first correlated alert", correlation_id=event.correlation_id))
    elif incident.status == "RESOLVED":
        transition_incident(session, incident.incident_id, "OPEN", actor="atlas-correlator",
            reason="new correlated alert indicates recurrence", occurred_at=now, correlation_id=event.correlation_id)
    incident.last_updated_at = now
    if incident.trace_context_json is None:
        incident.trace_context_json = current_trace_context()
    trace.get_current_span().set_attribute("atlas.incident_id", str(incident.incident_id))
    trace.get_current_span().set_attribute("atlas.service_id", event.service_id or "unknown")
    if session.get(IncidentAlertRecord, (incident.incident_id, alert.alert_id)) is None:
        session.add(IncidentAlertRecord(incident_id=incident.incident_id, alert_id=alert.alert_id, rationale=rationale))
    if session.get(IncidentServiceRecord, (incident.incident_id, event.service_id or "")) is None:
        session.add(IncidentServiceRecord(incident_id=incident.incident_id, service_id=event.service_id or ""))
    incident.correlation_rationale = rationale


@traced("detection.process_telemetry", "atlas.detection")
def process_telemetry(session: Session, event) -> None:
    """Process one newly consumed telemetry event in the consumer DB transaction."""
    from atlas.domain import TelemetryEvent
    active_span = trace.get_current_span()
    if event is not None:
        active_span.set_attribute("atlas.event_id", str(event.event_id))
        if event.service_id:
            active_span.set_attribute("atlas.service_id", event.service_id)
    if not isinstance(event.payload, TelemetryEvent) or event.service_id is None:
        return
    p = event.payload
    prior_result = session.get(DetectionResultRecord, (event.event_id, DETECTOR_VERSION))
    if prior_result:
        return
    state_rows = session.scalars(select(DetectionResultRecord).join(EventRecord,
        DetectionResultRecord.event_id == EventRecord.event_id).where(
        EventRecord.environment_id == event.environment_id, EventRecord.service_id == event.service_id,
        EventRecord.telemetry_metric_name == p.metric_name,
        EventRecord.occurred_at < event.occurred_at,
        EventRecord.occurred_at >= event.occurred_at - WINDOW,
    ).order_by(EventRecord.occurred_at.desc()).limit(MAX_SAMPLES)).all()
    gap_row = next((row for row in state_rows if row.status == "gap_warmup"), None)
    if gap_row:
        gap_time = session.get(EventRecord, gap_row.event_id).occurred_at
        state_rows = [row for row in state_rows if session.get(EventRecord, row.event_id).occurred_at > gap_time]
    latest = state_rows[0] if state_rows else None
    latest_event = session.get(EventRecord, latest.event_id) if latest else None
    if latest_event and event.occurred_at < latest_event.occurred_at - LATE_ALLOWANCE:
        session.add(DetectionResultRecord(event_id=event.event_id, detector_version=DETECTOR_VERSION,
            status="late_ignored", observed_value=p.value, baseline_median=None, baseline_mad=None,
            robust_score=None, is_anomalous=False, explanation="Event arrived beyond the 120-second late allowance."))
        return
    if latest_event and event.occurred_at - latest_event.occurred_at > STALE_AFTER:
        session.add(DetectionResultRecord(event_id=event.event_id, detector_version=DETECTOR_VERSION,
            status="gap_warmup", observed_value=p.value, baseline_median=None, baseline_mad=None,
            robust_score=None, is_anomalous=False, explanation="Telemetry gap exceeded 90 seconds; baseline and persistence restarted."))
        return
    # Warm-up samples are valid baseline observations; anomaly samples are not.
    values = [r.observed_value for r in state_rows if r.status in {"warmup", "scored"} and not r.is_outlier]
    stats = robust_stats(values, p.value, p.metric_name) if p.metric_name in SCALE_FLOORS and len(values) >= MIN_SAMPLES else None
    score = stats.score if stats else None
    outlier = bool(stats and score >= THRESHOLD)
    recent = [r for r in state_rows[:PERSISTENCE_N - 1] if r.status == "scored" and r.is_outlier]
    anomalous = outlier and len(recent) + 1 >= PERSISTENCE_K
    explanation = (f"Observed {p.value:g}; prior rolling median {stats.median:g}, MAD {stats.mad:g}, "
        f"robust score {score:.2f} (threshold {THRESHOLD:g}; scale floor {SCALE_FLOORS[p.metric_name]:g})."
        if stats else f"Baseline warming: {len(values)}/{MIN_SAMPLES} prior samples; current value {p.value:g}.")
    session.add(DetectionResultRecord(event_id=event.event_id, detector_version=DETECTOR_VERSION,
        status="scored" if stats else "warmup", observed_value=p.value,
        baseline_median=stats.median if stats else None, baseline_mad=stats.mad if stats else None,
        robust_score=score, is_outlier=outlier, is_anomalous=anomalous, explanation=explanation))
    session.flush()
    if not anomalous:
        # Baseline excludes anomalous values after detection to reduce contamination.
        _close_recovered_alert(session, session.get(EventRecord, event.event_id), p.metric_name, score, state_rows)
        return
    series_key = f"{event.environment_id}:{event.service_id}:{p.metric_name}:{DETECTOR_VERSION}"
    alert = session.scalar(select(AlertRecord).where(AlertRecord.environment_id == event.environment_id,
        AlertRecord.service_id == event.service_id, AlertRecord.metric_name == p.metric_name,
        AlertRecord.status == "open").order_by(AlertRecord.first_detected_at.desc()))
    if alert is None:
        previous = session.scalar(select(AlertRecord).where(AlertRecord.environment_id == event.environment_id,
            AlertRecord.service_id == event.service_id, AlertRecord.metric_name == p.metric_name,
            AlertRecord.status == "resolved").order_by(AlertRecord.last_updated_at.desc()))
        if previous and event.occurred_at - previous.last_updated_at < timedelta(seconds=120):
            return
    if alert is None:
        fingerprint = hashlib.sha256(f"{series_key}:{event.event_id}".encode()).hexdigest()
        alert_id = uuid5(NAMESPACE_URL, f"atlas:alert:{fingerprint}:{event.event_id}")
        alert = AlertRecord(alert_id=alert_id, fingerprint=fingerprint,
            environment_id=event.environment_id, service_id=event.service_id,
            detector_name=DETECTOR_NAME, detector_version=DETECTOR_VERSION,
            detector_config={"window_seconds": int(WINDOW.total_seconds()), "max_samples": MAX_SAMPLES,
                "minimum_samples": MIN_SAMPLES, "threshold": THRESHOLD,
                "recovery_threshold": RECOVERY_THRESHOLD, "persistence_k": PERSISTENCE_K,
                "persistence_n": PERSISTENCE_N, "clear_windows": CLEAR_WINDOWS,
                "stale_after_seconds": int(STALE_AFTER.total_seconds()),
                "late_allowance_seconds": int(LATE_ALLOWANCE.total_seconds()),
                "scale_floors": SCALE_FLOORS},
            metric_name=p.metric_name, observed_value=p.value, baseline_value=stats.median,
            score=score or 0, severity_signal=_severity(session, event.service_id, p.metric_name, score or 0),
            window_start=event.occurred_at - WINDOW, window_end=event.occurred_at,
            first_detected_at=event.occurred_at, last_updated_at=event.occurred_at,
            status="open", explanation=explanation)
        session.add(alert)
        session.flush()
        investigation_metrics.increment("atlas_alerts_generated_total")
        _upsert_incident(session, alert, session.get(EventRecord, event.event_id), _type(session, session.get(EventRecord, event.event_id), p.metric_name))
    else:
        alert.observed_value, alert.score, alert.last_updated_at = p.value, score or 0, event.occurred_at
    if session.get(AlertEventRecord, (alert.alert_id, event.event_id)) is None:
        session.add(AlertEventRecord(alert_id=alert.alert_id, event_id=event.event_id, relation="support"))


def _close_recovered_alert(session: Session, event: EventRecord, metric: str, score: float | None,
                           prior_rows: list[DetectionResultRecord]) -> None:
    if score is None or score > RECOVERY_THRESHOLD:
        return
    fingerprint_prefix = f"{event.environment_id}:{event.service_id}:{metric}:{DETECTOR_VERSION}"
    # Three consecutive in-band values end an episode. Outliers are retained in the stream,
    # so an alert is not cleared by a single noisy point.
    clear_count = 1
    for row in prior_rows:
        if row.status != "scored" or row.robust_score is None or row.robust_score > RECOVERY_THRESHOLD:
            break
        clear_count += 1
        if clear_count >= CLEAR_WINDOWS:
            break
    if clear_count < CLEAR_WINDOWS:
        return
    alert = session.scalar(select(AlertRecord).where(AlertRecord.environment_id == event.environment_id,
        AlertRecord.service_id == event.service_id, AlertRecord.metric_name == metric,
        AlertRecord.status == "open").order_by(AlertRecord.first_detected_at.desc()))
    if alert is None:
        return
    alert.status = "resolved"
    alert.last_updated_at = event.occurred_at
    session.add(AlertEventRecord(alert_id=alert.alert_id, event_id=event.event_id, relation="recovery"))
