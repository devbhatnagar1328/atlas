"""Deterministic numeric features available strictly before prediction time."""
from __future__ import annotations

from datetime import datetime, timedelta
from math import isfinite, sqrt
from statistics import fmean
from typing import Iterable

from atlas.domain import EventEnvelope, EventType, TelemetryEvent
from atlas.ml import FEATURE_SCHEMA_VERSION
from atlas.simulator import METRICS
from atlas.topology import DEPENDENCIES, SERVICES

LOOKBACK_SECONDS = 300
DEFAULT_CADENCE_SECONDS = 30
METRIC_NAMES = tuple(name for name, _unit in METRICS)
CRITICALITY_RANK = {"low": 1., "medium": 2., "high": 3., "critical": 4.}


def feature_names() -> tuple[str, ...]:
    names: list[str] = []
    for metric in METRIC_NAMES:
        names.extend(f"{metric}_{suffix}" for suffix in
                     ("latest", "mean", "max", "p95", "std", "slope_per_min", "count", "age_seconds", "coverage"))
    names.extend(("service_criticality_rank", "dependency_count", "dependent_count",
                  "recent_change_count", "recent_deployment_count"))
    return tuple(names)


FEATURE_NAMES = feature_names()


def extract_features(events: Iterable[EventEnvelope], service_id: str,
                     prediction_at: datetime, *, lookback_seconds: int = LOOKBACK_SECONDS,
                     cadence_seconds: int = DEFAULT_CADENCE_SECONDS) -> dict[str, float | None]:
    """Build one feature row; events at prediction_at and later are excluded."""
    if prediction_at.tzinfo is None or prediction_at.utcoffset() is None:
        raise ValueError("prediction_at must be timezone-aware")
    if lookback_seconds <= 0 or cadence_seconds <= 0:
        raise ValueError("feature windows must be positive")
    start = prediction_at - timedelta(seconds=lookback_seconds)
    candidates = [event for event in events if event.occurred_at < prediction_at and
                  event.occurred_at >= start]
    telemetry: dict[str, list[tuple[datetime, float]]] = {metric: [] for metric in METRIC_NAMES}
    recent_changes = recent_deployments = 0
    for event in candidates:
        if event.service_id != service_id:
            continue
        if event.event_type == EventType.TELEMETRY and isinstance(event.payload, TelemetryEvent):
            if event.payload.metric_name in telemetry:
                telemetry[event.payload.metric_name].append((event.occurred_at, event.payload.value))
        elif event.event_type in {EventType.CHANGE, EventType.DEPLOYMENT}:
            recent_changes += 1
            recent_deployments += event.event_type == EventType.DEPLOYMENT

    result: dict[str, float | None] = {}
    expected = max(1, lookback_seconds // cadence_seconds)
    for metric in METRIC_NAMES:
        points = sorted(telemetry[metric])
        values = [value for _at, value in points]
        prefix = f"{metric}_"
        if values:
            mean = fmean(values)
            p95_index = max(0, min(len(values) - 1, int(.95 * (len(values) - 1))))
            ordered = sorted(values)
            variance = fmean((value - mean) ** 2 for value in values)
            # Least-squares slope using minutes before prediction time.
            xs = [(at - points[0][0]).total_seconds() / 60 for at, _ in points]
            x_mean = fmean(xs)
            denom = sum((x - x_mean) ** 2 for x in xs)
            slope = (sum((x - x_mean) * (v - mean) for x, v in zip(xs, values)) / denom
                     if denom else 0.)
            result.update({prefix + "latest": values[-1], prefix + "mean": mean,
                prefix + "max": max(values), prefix + "p95": ordered[p95_index],
                prefix + "std": sqrt(variance), prefix + "slope_per_min": slope,
                prefix + "count": float(len(values)),
                prefix + "age_seconds": (prediction_at - points[-1][0]).total_seconds(),
                prefix + "coverage": min(1., len(values) / expected)})
        else:
            result.update({prefix + suffix: None for suffix in
                ("latest", "mean", "max", "p95", "std", "slope_per_min")})
            result[prefix + "count"] = 0.
            result[prefix + "age_seconds"] = float(lookback_seconds)
            result[prefix + "coverage"] = 0.

    service = next(item for item in SERVICES if item.service_id == service_id)
    dependencies = [edge for edge in DEPENDENCIES if edge.service_id == service_id]
    dependents = [edge for edge in DEPENDENCIES if edge.depends_on_service_id == service_id]
    result.update({"service_criticality_rank": CRITICALITY_RANK[service.criticality],
        "dependency_count": float(len(dependencies)), "dependent_count": float(len(dependents)),
        "recent_change_count": float(recent_changes), "recent_deployment_count": float(recent_deployments)})
    if set(result) != set(FEATURE_NAMES):
        raise AssertionError("feature extraction does not match the published schema")
    return result


def validate_features(features: dict[str, object]) -> None:
    if set(features) != set(FEATURE_NAMES):
        missing, extra = set(FEATURE_NAMES) - set(features), set(features) - set(FEATURE_NAMES)
        raise ValueError(f"feature schema mismatch; missing={sorted(missing)}, extra={sorted(extra)}")
    for name, value in features.items():
        if value is not None:
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError(f"feature {name} must be numeric or null")
            if not isfinite(float(value)):
                raise ValueError(f"feature {name} must be finite")
