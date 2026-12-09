"""Offline synthetic-scenario evaluation; labels are read only in this module."""
from __future__ import annotations

import json
from collections import Counter
from datetime import datetime, timezone

from sqlalchemy import select, func

from atlas.detection import process_telemetry
from atlas.domain import TelemetryEvent
from atlas.persistence.db import make_engine, make_session_factory
from atlas.persistence.models import Base, AlertEventRecord, AlertRecord, DetectionResultRecord, EventRecord, IncidentAlertRecord, IncidentRecord
from atlas.persistence.repository import persist_consumed_event, seed_service_catalog
from atlas.scenarios import SCENARIOS
from atlas.simulator import simulate_scenario


def evaluate() -> dict:
    per_scenario = {}
    for scenario_id, scenario in SCENARIOS.items():
        engine = make_engine("sqlite:///:memory:")
        Base.metadata.create_all(engine)
        sessions = make_session_factory(engine)
        with sessions() as session:
            seed_service_catalog(session)
        events = simulate_scenario(scenario)
        with sessions() as session:
            for offset, event in enumerate(events):
                persist_consumed_event(session, event, consumer_name="offline-evaluation",
                    source_topic="evaluation", source_partition=0, source_offset=offset,
                    on_new_delivery=process_telemetry)
        evidence = {(item.service_id, item.signal) for item in scenario.expected_evidence if item.signal in {
            "availability_pct", "cpu_pct", "error_rate", "latency_ms", "queue_depth", "request_rate"}}
        with sessions() as session:
            records = session.scalars(select(DetectionResultRecord).join(EventRecord,
                DetectionResultRecord.event_id == EventRecord.event_id)).all()
            pairs = session.execute(select(DetectionResultRecord.is_anomalous,
                EventRecord.service_id, EventRecord.telemetry_metric_name, EventRecord.payload_json).join(
                    EventRecord, DetectionResultRecord.event_id == EventRecord.event_id)).all()
            tp = fp = fn = 0
            for predicted, service_id, metric, payload in pairs:
                truth = payload.get("phase") == "fault" and (service_id, metric) in evidence
                tp += bool(predicted and truth)
                fp += bool(predicted and not truth)
                fn += bool(truth and not predicted)
            alerts = session.scalars(select(AlertRecord)).all()
            incidents = session.scalars(select(IncidentRecord)).all()
            # At 30-second cadence this scenario emits 7 services × 6 metrics.
            duration = (max(e.occurred_at for e in events) - min(e.occurred_at for e in events)).total_seconds()
            service_hours = len({e.service_id for e in events if e.service_id}) * duration / 3600
            precision = tp / (tp + fp) if tp + fp else 0.
            recall = tp / (tp + fn) if tp + fn else 0.
            matching_alerts = [a for a in alerts if (a.service_id, a.metric_name) in evidence]
            false_alert_episodes = 0
            for alert in alerts:
                support = session.scalars(select(EventRecord).join(AlertEventRecord,
                    AlertEventRecord.event_id == EventRecord.event_id).where(
                        AlertEventRecord.alert_id == alert.alert_id,
                        AlertEventRecord.relation == "support")).all()
                if not any(e.payload_json.get("phase") == "fault" and
                           (e.service_id, e.telemetry_metric_name) in evidence for e in support):
                    false_alert_episodes += 1
            delays = []
            for alert in matching_alerts:
                supported = session.scalars(select(EventRecord).join(AlertEventRecord,
                    AlertEventRecord.event_id == EventRecord.event_id).where(AlertEventRecord.alert_id == alert.alert_id)).all()
                valid = [e for e in supported if e.payload_json.get("phase") == "fault"]
                if valid: delays.append(max(0., (min(e.occurred_at for e in valid) -
                    events[0].occurred_at).total_seconds() - scenario.fault_onset_seconds))
            per_scenario[scenario_id] = {
                "seed": scenario.seed, "scenario_version": scenario.version,
                "precision": round(precision, 4), "recall": round(recall, 4),
                "false_alerts_per_service_hour": round(false_alert_episodes / service_hours, 4) if service_hours else 0.,
                "detection_delay_seconds": min(delays) if delays else None,
                "alert_count": len(alerts), "incident_count": len(incidents),
                "grouping_accuracy": len(incidents) == 1,
                "expected_signal_matches": len(matching_alerts),
                "severity_exact_match": bool(any(i.severity == scenario.expected_severity.value for i in incidents)),
                "incident_type_exact_match": bool(any(i.incident_type == scenario.incident_type.value for i in incidents)),
                "duplicate_prevention": len(records) == sum(e.event_type.value == "telemetry" for e in events),
                "evaluated_events": len(records),
            }
        engine.dispose()
    totals = Counter()
    for row in per_scenario.values():
        totals["alerts"] += row["alert_count"]
        totals["incidents"] += row["incident_count"]
    return {"detector": "rolling_median_mad", "detector_version": "1.0",
        "config": {"window_seconds": 3600, "min_samples": 5, "threshold": 6,
                   "persistence": "2 of 3", "scale_floor": "metric-specific"},
        "limitations": "Synthetic scenario labels measure agreement with this simulator only; they do not establish production accuracy.",
        "aggregate": {"scenario_count": len(per_scenario), "alerts": totals["alerts"], "incidents": totals["incidents"]},
        "per_scenario": per_scenario}


def main() -> None:
    print(json.dumps(evaluate(), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
