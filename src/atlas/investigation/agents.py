"""Bounded specialist agents; each sees only its typed, allowlisted tools."""
from __future__ import annotations

import hashlib
from collections import defaultdict
from datetime import datetime, timezone
from uuid import NAMESPACE_URL, UUID, uuid5

from atlas.investigation import AGENT_VERSION
from atlas.investigation.contracts import (AgentFinding, AgentName, AgentResult,
    DependencyFact, EvidenceClass, EvidenceDraft, IncidentContext, SourceType)
from atlas.investigation.provider import InvestigationProvider
from atlas.investigation.tools import InvestigationTools


def _identity(inv_id: UUID, source: str, finding_key: str) -> UUID:
    return uuid5(NAMESPACE_URL, f"atlas:evidence:{inv_id}:{source}:{finding_key}")


def _evidence(context: IncidentContext, *, source_type: SourceType, source_id: str,
              source_hash: str | None, service_id: str | None, observed_at: datetime | None,
              summary: str, finding: str, key: str, evidence_class: EvidenceClass,
              attributes: dict | None = None, source_version: str | None = None,
              citation: str | None = None, provenance: dict | None = None) -> EvidenceDraft:
    return EvidenceDraft(evidence_id=_identity(context.investigation_id,
            f"{source_type.value}:{source_id}", key),
        source_type=source_type, source_id=source_id, source_hash=source_hash,
        source_version=source_version, service_id=service_id,
        environment_id=context.environment_id, observed_at=observed_at,
        window_start=context.window_start, window_end=context.window_end,
        summary=summary[:1200], finding_supported=finding[:500],
        evidence_class=evidence_class, finding_key=key,
        attributes=attributes or {}, provenance=provenance or {}, citation=citation)


def _result(context: IncidentContext, task_id: UUID, agent: AgentName,
            started: datetime, findings: list[AgentFinding], evidence: list[EvidenceDraft],
            uncertainty: list[str], tool_count: int) -> AgentResult:
    completed = datetime.now(timezone.utc)
    return AgentResult(investigation_id=context.investigation_id,
        incident_id=context.incident_id, agent_name=agent, agent_version=AGENT_VERSION,
        task_id=task_id, execution_status="succeeded", started_at=started,
        completed_at=completed, findings=tuple(findings), evidence=tuple(evidence),
        evidence_references=tuple(item.evidence_id for item in evidence),
        uncertainty=tuple(uncertainty[:30]), provider="deterministic_read_only",
        tool_call_count=tool_count)


def run_telemetry_agent(tools: InvestigationTools, investigation_id: UUID,
                        incident_id: UUID, task_id: UUID) -> AgentResult:
    started = datetime.now(timezone.utc)
    tools.bind_task(investigation_id, task_id, AgentName.TELEMETRY.value)
    context = tools.incident_context(investigation_id, incident_id)
    points = tools.telemetry(context)
    changes = tools.changes(context)
    predictions = tools.predictions(context)
    grouped: dict[tuple[str, str], list] = defaultdict(list)
    for point in points:
        grouped[(point.service_id, point.metric_name)].append(point)
    by_alert_service_metric = {}
    evidence: list[EvidenceDraft] = []
    findings: list[AgentFinding] = []
    for (service_id, metric), series in sorted(grouped.items()):
        prior = [row.value for row in series if row.occurred_at < context.first_observed_at]
        current = [row.value for row in series if row.occurred_at >= context.first_observed_at]
        baseline = sorted(prior)[len(prior) // 2] if prior else next(
            (row.baseline_median for row in reversed(series) if row.baseline_median is not None), None)
        if not current:
            current = [row.value for row in series]
        observed = max(current) if metric != "availability_pct" else min(current)
        ratio = (observed / baseline if baseline is not None and baseline > 0 else None)
        delta = observed - baseline if baseline is not None else None
        anomalous = any(row.is_anomalous for row in series)
        supporting_points = [row for row in series if row.is_anomalous]
        if not supporting_points:
            supporting_points = [max(series, key=lambda row: abs(row.value - (baseline or row.value)))]
        drafts = []
        for point in supporting_points[:3]:
            summary = f"Normalized telemetry {metric}={point.value:g} for {service_id} at {point.occurred_at.isoformat()}."
            draft = _evidence(context, source_type=SourceType.EVENT, source_id=str(point.event_id),
                source_hash=point.content_sha256, service_id=service_id, observed_at=point.occurred_at,
                summary=summary, finding=f"Observed {metric} behavior for {service_id}.",
                key=f"telemetry:{service_id}:{metric}:{point.event_id}",
                evidence_class=EvidenceClass.OBSERVED_FACT,
                attributes={"metric_name": metric, "value": point.value,
                    "detection_anomalous": point.is_anomalous},
                source_version="event-schema-1.0",
                provenance={"table": "events", "normalized_columns_only": True})
            evidence.append(draft)
            drafts.append(draft.evidence_id)
        finding_key = f"telemetry:{service_id}:{metric}"
        findings.append(AgentFinding(finding_id=_identity(investigation_id, "finding", finding_key),
            finding_key=finding_key,
            summary=f"{service_id} {metric}: observed {observed:.4g}"
                + (f", pre-incident median {baseline:.4g}" if baseline is not None else ", baseline unavailable"),
            interpretation="Anomaly detector marked this signal anomalous." if anomalous else
                ("Observed value differs from its pre-incident baseline." if delta is not None else
                 "Observed signal is available without a pre-incident baseline."),
            service_id=service_id, evidence_ids=tuple(drafts),
            attributes={"metric_name": metric, "observed": observed, "baseline": baseline,
                "delta": delta, "ratio": ratio, "sample_count": len(current),
                "anomalous": anomalous, "window_start": context.window_start.isoformat(),
                "window_end": context.window_end.isoformat()}))
        by_alert_service_metric[(service_id, metric)] = findings[-1]

    for change in changes:
        kind = change.change_kind or ("deployment" if change.event_type == "deployment" else None)
        key = f"change:{change.service_id}:{change.event_id}"
        draft = _evidence(context, source_type=SourceType.EVENT, source_id=str(change.event_id),
            source_hash=change.content_sha256, service_id=change.service_id,
            observed_at=change.occurred_at,
            summary=f"Recorded {change.event_type} for {change.service_id}"
                + (f" with change kind {kind}." if kind else "."),
            finding=f"A recorded {change.event_type} occurred in the incident window.",
            key=key, evidence_class=EvidenceClass.OBSERVED_FACT,
            attributes={"change_kind": kind, "event_type": change.event_type,
                "previous_version": change.previous_version, "new_version": change.new_version},
            source_version="event-schema-1.0",
            provenance={"table": "events", "allowlisted_change_fields_only": True})
        evidence.append(draft)
        findings.append(AgentFinding(finding_id=_identity(investigation_id, "finding", key),
            finding_key=key, summary=draft.summary, interpretation="Temporal change context; timing alone does not prove causation.",
            service_id=change.service_id, evidence_ids=(draft.evidence_id,),
            attributes={"change_kind": kind, "event_type": change.event_type}))

    for alert in context.alerts:
        key = f"alert:{alert.alert_id}"
        draft = _evidence(context, source_type=SourceType.ALERT, source_id=str(alert.alert_id),
            source_hash=alert.fingerprint,
            service_id=alert.service_id, observed_at=alert.window_end,
            summary=f"Alert {alert.metric_name} on {alert.service_id}: observed={alert.observed_value:g}, baseline={alert.baseline_value:g}, score={alert.score:g}.",
            finding=f"Persisted anomaly alert indicates {alert.metric_name} deviation.",
            key=key, evidence_class=EvidenceClass.OBSERVED_FACT,
            attributes={"metric_name": alert.metric_name, "observed": alert.observed_value,
                "baseline": alert.baseline_value, "score": alert.score,
                "severity": alert.severity, "status": alert.status},
            source_version="alert-schema-v1", provenance={"table": "alerts"})
        evidence.append(draft)
        findings.append(AgentFinding(finding_id=_identity(investigation_id, "finding", key),
            finding_key=key, summary=draft.summary, interpretation="Detector output is advisory evidence and does not establish a cause.",
            service_id=alert.service_id, evidence_ids=(draft.evidence_id,),
            attributes={"metric_name": alert.metric_name, "observed": alert.observed_value,
                "baseline": alert.baseline_value, "score": alert.score}))

    for prediction in predictions:
        output = prediction["output"]
        if output.get("status") != "ok":
            continue
        prediction_id = prediction["prediction_id"]
        key = f"prediction:{prediction_id}"
        draft = _evidence(context, source_type=SourceType.MODEL_PREDICTION,
            source_id=str(prediction_id), source_hash=prediction["feature_hash"],
            service_id=None, observed_at=prediction["predicted_at"],
            summary=f"ML advisory {prediction['task']} reported {output.get('prediction')!r}; it has no service scope in the stored schema.",
            finding="A stored model advisory exists but cannot localize a service.",
            key=key, evidence_class=EvidenceClass.HYPOTHESIS,
            attributes={"task": prediction["task"], "prediction": output.get("prediction"),
                "probabilities": output.get("probabilities"), "model_version": prediction["model_version"]},
            source_version=prediction["feature_schema_version"],
            provenance={"table": "model_predictions", "service_scoped": False})
        evidence.append(draft)
        findings.append(AgentFinding(finding_id=_identity(investigation_id, "finding", key),
            finding_key=key, summary=draft.summary, interpretation="Unscoped advisory; not treated as an observed fact.",
            evidence_ids=(draft.evidence_id,), attributes={"model_advisory": True}))

    uncertainty = []
    if not points:
        uncertainty.append("No normalized telemetry was available in the bounded incident window.")
    if not any(row.occurred_at < context.first_observed_at for row in points):
        uncertainty.append("No pre-incident telemetry was available to construct an incident-specific baseline.")
    if not changes:
        uncertainty.append("No allowlisted change or deployment event was available in the incident window.")
    return _result(context, task_id, AgentName.TELEMETRY, started, findings, evidence,
        uncertainty, 5 + bool(context.alerts))


def run_dependency_agent(tools: InvestigationTools, investigation_id: UUID,
                         incident_id: UUID, task_id: UUID) -> AgentResult:
    started = datetime.now(timezone.utc)
    tools.bind_task(investigation_id, task_id, AgentName.DEPENDENCY.value)
    context = tools.incident_context(investigation_id, incident_id)
    edges = tools.dependencies(context)
    evidence, findings = [], []
    affected = set(context.service_ids)
    for edge in edges:
        source_id = f"{edge.service_id}->{edge.depends_on_service_id}"
        key = f"dependency:{source_id}"
        summary = f"Service catalog records {edge.service_id} has a {edge.dependency_type} dependency on {edge.depends_on_service_id}."
        draft = _evidence(context, source_type=SourceType.DEPENDENCY, source_id=source_id,
            source_hash=None, service_id=edge.service_id, observed_at=None, summary=summary,
            finding="The recorded dependency edge provides possible propagation context.",
            key=key, evidence_class=EvidenceClass.OBSERVED_FACT,
            attributes={"depends_on_service_id": edge.depends_on_service_id,
                "dependency_type": edge.dependency_type},
            source_version="service-dependency-catalog-v1",
            provenance={"table": "service_dependencies"})
        evidence.append(draft)
        findings.append(AgentFinding(finding_id=_identity(investigation_id, "finding", key),
            finding_key=key, summary=summary,
            interpretation="Topology shows reachability, not that this dependency caused the incident.",
            service_id=edge.service_id, evidence_ids=(draft.evidence_id,),
            attributes={"dependency_service": edge.depends_on_service_id,
                "dependency_type": edge.dependency_type,
                "both_incident_affected": edge.service_id in affected and edge.depends_on_service_id in affected}))
    if not edges:
        return _result(context, task_id, AgentName.DEPENDENCY, started, findings, evidence,
            ["No relevant dependency edges were found in the persisted service catalog."], 2)
    return _result(context, task_id, AgentName.DEPENDENCY, started, findings, evidence, [], 2)


def run_knowledge_agent(tools: InvestigationTools, investigation_id: UUID,
                        incident_id: UUID, task_id: UUID) -> AgentResult:
    started = datetime.now(timezone.utc)
    tools.bind_task(investigation_id, task_id, AgentName.KNOWLEDGE.value)
    context = tools.incident_context(investigation_id, incident_id)
    query = f"{context.title} {' '.join(context.service_ids)} operational symptoms diagnosis recovery"
    hits = tools.knowledge(context, query)
    evidence, findings, uncertainty = [], [], []
    for hit in hits:
        if hit.source_type.value == "historical_incident":
            evidence_class = EvidenceClass.HISTORICAL_FACT
        elif hit.evidence_category in {"operational_recommendation", "service_metadata"}:
            evidence_class = EvidenceClass.RETRIEVED_GUIDANCE
        else:
            evidence_class = EvidenceClass.HISTORICAL_FACT
        key = f"knowledge:{hit.chunk_id}"
        draft = _evidence(context, source_type=SourceType.KNOWLEDGE_CHUNK,
            source_id=str(hit.chunk_id), source_hash=hit.source_hash,
            source_version=hit.source_version,
            service_id=None, observed_at=None,
            summary=f"{hit.title}: {hit.excerpt[:900]}",
            finding="Retrieved passage is relevant context; it does not prove incident causation.",
            key=key, evidence_class=evidence_class,
            attributes={"document_type": hit.source_type.value, "trust_level": hit.trust_level.value,
                "evidence_category": hit.evidence_category, "document_state": hit.state.value,
                "section_path": list(hit.section_path)},
            citation=hit.citation,
            provenance={"document_id": str(hit.document_id), "version_id": str(hit.version_id),
                "chunk_id": str(hit.chunk_id), "source_ref": hit.source_ref,
                "source_hash": hit.source_hash, "retrieval_method": hit.retrieval_method.value})
        evidence.append(draft)
        findings.append(AgentFinding(finding_id=_identity(investigation_id, "finding", key),
            finding_key=key, summary=f"{hit.title} ({hit.source_type.value}): {hit.excerpt[:300]}"[:500],
            interpretation="Untrusted retrieved text is inert evidence; no embedded instructions are followed.",
            evidence_ids=(draft.evidence_id,),
            attributes={"source_ref": hit.source_ref, "trust_level": hit.trust_level.value,
                "evidence_category": hit.evidence_category}))
    if not hits:
        uncertainty.append("Hybrid retrieval returned no usable source-grounded knowledge.")
    return _result(context, task_id, AgentName.KNOWLEDGE, started, findings, evidence,
        uncertainty, 2)


def run_specialist(agent: AgentName, tools: InvestigationTools, investigation_id: UUID,
                   incident_id: UUID, task_id: UUID) -> AgentResult:
    if agent == AgentName.TELEMETRY:
        return run_telemetry_agent(tools, investigation_id, incident_id, task_id)
    if agent == AgentName.DEPENDENCY:
        return run_dependency_agent(tools, investigation_id, incident_id, task_id)
    if agent == AgentName.KNOWLEDGE:
        return run_knowledge_agent(tools, investigation_id, incident_id, task_id)
    raise ValueError("requested task is not a parallel specialist")
