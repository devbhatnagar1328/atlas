"""Source adapters and idempotent version/chunk/embedding indexing lifecycle."""
from __future__ import annotations

import hashlib
import json
import re
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from sqlalchemy import func, select, text
from sqlalchemy.orm import Session

from atlas.domain import ChangeEvent, DeploymentEvent, EventType
from atlas.knowledge import CHUNKER_VERSION, DOCUMENT_SCHEMA_VERSION, EMBEDDING_MODEL_VERSION
from atlas.knowledge.chunking import (MAX_CHUNKS_PER_DOCUMENT, chunk_markdown,
    parse_front_matter, redact_secrets, sha256_text)
from atlas.knowledge.embedding import Embedder, MAX_EMBED_BATCH
from atlas.knowledge.schemas import KnowledgeDocument, KnowledgeState, KnowledgeType, TrustLevel
from atlas.persistence.models import (AlertRecord, EventRecord, IncidentAlertRecord,
    IncidentRecord, IncidentServiceRecord, KnowledgeChunkRecord, KnowledgeDocumentRecord,
    KnowledgeDocumentVersionRecord, KnowledgeEmbeddingRecord, KnowledgeIngestionFailureRecord,
    KnowledgeIngestionRunRecord, ServiceDependencyRecord, ServiceRecord, utc_now)
from atlas.topology import DEPENDENCIES, SERVICES

MAX_RUNBOOK_FILES = 2000
MAX_PERSISTED_EVENTS = 10000
TELEMETRY_WINDOW_SECONDS = 300
TELEMETRY_LOOKBACK_HOURS = 24


def stable_document_id(document_type: KnowledgeType, source_ref: str) -> UUID:
    return uuid5(NAMESPACE_URL, f"atlas:knowledge:doc:{document_type.value}:{source_ref}")


def content_hash(document: KnowledgeDocument) -> str:
    payload = document.model_dump(mode="json", exclude={"source_updated_at"})
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _frontmatter_list(value: Any) -> tuple[str, ...]:
    if isinstance(value, list):
        values = value
    elif isinstance(value, str) and value:
        values = [value]
    else:
        return ()
    return tuple(redact_secrets(str(item)).strip()[:63] for item in values if str(item).strip())


def read_runbooks(directory: str | Path) -> tuple[list[KnowledgeDocument], set[str], list[tuple[str, Exception]]]:
    root = Path(directory).expanduser().resolve()
    if not root.is_dir():
        raise FileNotFoundError(f"runbook directory does not exist: {root}")
    files = sorted(root.rglob("*.md"))
    if len(files) > MAX_RUNBOOK_FILES:
        raise ValueError(f"runbook directory exceeds the {MAX_RUNBOOK_FILES}-file limit")
    docs: list[KnowledgeDocument] = []
    seen_refs: set[str] = set()
    failures: list[tuple[str, Exception]] = []
    for path in files:
        source_ref = "runbook:invalid-path"
        try:
            resolved = path.resolve(strict=True)
            relative = resolved.relative_to(root).as_posix()
            source_ref = f"runbook:{relative}"
            seen_refs.add(source_ref)
            if not resolved.is_file() or resolved.stat().st_size > 2_000_000:
                raise ValueError("runbook must be a regular Markdown file no larger than 2 MB")
            raw = resolved.read_text(encoding="utf-8")
            metadata, body = parse_front_matter(raw)
            body = redact_secrets(body).strip()
            if not body:
                raise ValueError("runbook has no body text")
            title_match = re.search(r"^#\s+(.+?)\s*#*\s*$", body, re.MULTILINE)
            title = redact_secrets(title_match.group(1)).strip() if title_match else resolved.stem.replace("-", " ").title()
            services = _frontmatter_list(metadata.get("services"))
            families = _frontmatter_list(metadata.get("incident_families"))
            tags = _frontmatter_list(metadata.get("tags"))
            docs.append(KnowledgeDocument(document_type=KnowledgeType.RUNBOOK,
                title=title, body=body, source_ref=source_ref,
                source_version=sha256_text(raw), service_id=services[0] if len(services) == 1 else None,
                incident_family=families[0] if len(families) == 1 else None, tags=tags,
                metadata={"services": list(services), "incident_families": list(families),
                    "evidence_category": "operational_recommendation"},
                provenance={"kind": "local_markdown", "relative_path": relative},
                trust_level=TrustLevel.MAINTAINED))
        except Exception as exc:
            seen_refs.add(source_ref)
            failures.append((source_ref, exc))
    return docs, seen_refs, failures


def collect_service_documents(session: Session) -> list[KnowledgeDocument]:
    docs = []
    service_rows = session.scalars(select(ServiceRecord).order_by(ServiceRecord.service_id)).all()
    dependency_rows = session.scalars(select(ServiceDependencyRecord)).all()
    if not service_rows:
        # Unit/offline fallback uses the same static service catalog and topology.
        services = SERVICES
        dependencies = DEPENDENCIES
    else:
        services = service_rows
        dependencies = dependency_rows
    for service in services:
        edges = sorted((edge for edge in dependencies if edge.service_id == service.service_id),
                       key=lambda edge: edge.depends_on_service_id)
        dependents = sorted(edge.service_id for edge in dependencies
                            if edge.depends_on_service_id == service.service_id)
        dependency_text = "\n".join(
            f"- {edge.depends_on_service_id} ({edge.dependency_type} dependency)" for edge in edges
        ) or "- No dependencies recorded."
        dependent_text = "\n".join(f"- {service_id}" for service_id in dependents) or "- No dependents recorded."
        body = (f"# {service.display_name}\n\n## Ownership and purpose\n"
            f"- Service ID: {service.service_id}\n- Owner team: {service.owner_team}\n"
            f"- Criticality: {service.criticality}\n\n## Dependencies\n{dependency_text}\n"
            f"\n## Dependent services\n{dependent_text}\n\n"
            "## Interfaces and operational constraints\n"
            "No interface contracts or runtime limits are recorded in the current service catalog.")
        source_ref = f"service:{service.service_id}"
        docs.append(KnowledgeDocument(document_type=KnowledgeType.SERVICE_DOCUMENTATION,
            title=f"{service.display_name} service profile", body=body, source_ref=source_ref,
            source_version="service-catalog-v1", service_id=service.service_id,
            tags=("service-profile", service.criticality),
            metadata={"owner_team": service.owner_team, "criticality": service.criticality,
                "dependencies": [edge.depends_on_service_id for edge in edges],
                "dependents": dependents, "evidence_category": "service_metadata"},
            provenance={"table": "services", "primary_key": service.service_id,
                "dependency_table": "service_dependencies"},
            trust_level=TrustLevel.GENERATED_METADATA))
    return docs


def collect_change_documents(session: Session) -> list[KnowledgeDocument]:
    rows = session.scalars(select(EventRecord).where(
        EventRecord.event_type.in_(("deployment", "change")),
        EventRecord.first_consumed_at.is_not(None)).order_by(EventRecord.occurred_at.desc()).limit(MAX_PERSISTED_EVENTS)).all()
    docs = []
    for row in rows:
        payload = row.payload_json
        if row.event_type == EventType.DEPLOYMENT.value:
            relevant = {key: payload.get(key) for key in ("previous_version", "new_version", "outcome")}
            title = f"Deployment record for {row.service_id or 'unknown service'}"
            summary = "A persisted deployment event was observed."
        else:
            relevant = {key: payload.get(key) for key in ("change_kind", "description")}
            title = f"Change record for {row.service_id or 'unknown service'}"
            summary = "A persisted operational change event was observed."
        safe = {key: redact_secrets(str(value))[:500] if value is not None else None
                for key, value in relevant.items()}
        content = json.dumps(safe, sort_keys=True, separators=(",", ":"))
        body = (f"# {title}\n\n{summary}\n\n- Event type: {row.event_type}\n"
            f"- Service: {row.service_id or 'not specified'}\n- Observed at: {row.occurred_at.isoformat()}\n"
            f"- Recorded fields: {content}\n")
        change_kind_raw = payload.get("change_kind")
        change_kind = redact_secrets(str(change_kind_raw))[:128] if change_kind_raw is not None else None
        source_ref = f"event:{row.event_id}"
        docs.append(KnowledgeDocument(document_type=KnowledgeType.CHANGE_RECORD,
            title=title, body=body, source_ref=source_ref, source_version=row.content_sha256,
            service_id=row.service_id, environment_id=row.environment_id,
            incident_family=None, tags=(row.event_type,),
            metadata={"evidence_category": "source_record", "recorded_outcome": safe.get("outcome"),
                "change_kind": change_kind},
            provenance={"table": "events", "event_id": str(row.event_id),
                "schema_version": row.schema_version, "content_sha256": row.content_sha256},
            trust_level=TrustLevel.SOURCE_RECORD, source_created_at=row.accepted_at,
            observed_at=row.occurred_at))
    return docs


def collect_historical_incidents(session: Session) -> list[KnowledgeDocument]:
    incidents = session.scalars(select(IncidentRecord).where(
        IncidentRecord.status.in_(("RESOLVED", "CLOSED"))).order_by(IncidentRecord.first_observed_at.desc()).limit(2000)).all()
    docs = []
    for incident in incidents:
        services = sorted(session.scalars(select(IncidentServiceRecord.service_id).where(
            IncidentServiceRecord.incident_id == incident.incident_id)).all())
        alert_ids = session.scalars(select(IncidentAlertRecord.alert_id).where(
            IncidentAlertRecord.incident_id == incident.incident_id)).all()
        evidence = []
        if alert_ids:
            evidence = session.scalars(select(AlertRecord.alert_id).where(
                AlertRecord.alert_id.in_(alert_ids))).all()
        body = (f"# {redact_secrets(incident.title)}\n\n{redact_secrets(incident.summary)}\n\n"
            f"- Incident type: {incident.incident_type} (rule-assigned; not a confirmed root cause)\n"
            f"- Severity: {incident.severity}\n- Affected services: {', '.join(services) or 'not recorded'}\n"
            f"- Lifecycle status: {incident.status}\n"
            "- Confirmed root cause: not recorded in the source incident schema.\n"
            "- Verified remediation outcome: not recorded in the source incident schema.\n")
        docs.append(KnowledgeDocument(document_type=KnowledgeType.HISTORICAL_INCIDENT,
            title=redact_secrets(incident.title)[:240], body=body,
            source_ref=f"incident:{incident.incident_id}",
            source_version=f"incident-summary-{incident.last_updated_at.isoformat()}",
            service_id=services[0] if len(services) == 1 else None,
            incident_family=incident.incident_type, severity=incident.severity,
            tags=(incident.status.lower(), incident.severity),
            metadata={"services": services, "alert_count": len(evidence),
                "root_cause_confirmed": False, "verification_outcome": None,
                "evidence_category": "historical_fact"},
            provenance={"table": "incidents", "incident_id": str(incident.incident_id),
                "alert_ids": [str(item) for item in evidence]},
            trust_level=TrustLevel.SOURCE_RECORD,
            source_created_at=incident.first_observed_at,
            source_updated_at=incident.last_updated_at, observed_at=incident.first_observed_at))
    return docs


def collect_telemetry_summaries(session: Session, *, now: datetime | None = None,
                                lookback_hours: int = TELEMETRY_LOOKBACK_HOURS) -> list[KnowledgeDocument]:
    now = now or utc_now()
    if lookback_hours < 1 or lookback_hours > 168:
        raise ValueError("telemetry lookback must be between 1 hour and 7 days")
    rows = session.scalars(select(EventRecord).where(
        EventRecord.event_type == "telemetry", EventRecord.first_consumed_at.is_not(None),
        EventRecord.occurred_at >= now - timedelta(hours=lookback_hours),
        EventRecord.telemetry_metric_name.is_not(None), EventRecord.telemetry_value.is_not(None)
    ).order_by(EventRecord.occurred_at.desc()).limit(MAX_PERSISTED_EVENTS)).all()
    buckets: dict[tuple[str, str, datetime], dict[str, list[tuple[datetime, float]]]] = defaultdict(lambda: defaultdict(list))
    for row in rows:
        start_seconds = int(row.occurred_at.timestamp()) // TELEMETRY_WINDOW_SECONDS * TELEMETRY_WINDOW_SECONDS
        window_start = datetime.fromtimestamp(start_seconds, timezone.utc)
        buckets[(row.environment_id, row.service_id or "unknown", window_start)][row.telemetry_metric_name].append(
            (row.occurred_at, float(row.telemetry_value)))
    docs = []
    for (environment, service_id, start), metrics in sorted(buckets.items()):
        end = start + timedelta(seconds=TELEMETRY_WINDOW_SECONDS)
        lines = [f"# Telemetry summary for {service_id}", "", f"- Environment: {environment}",
            f"- Window start: {start.isoformat()}", f"- Window end: {end.isoformat()}", "",
            "## Aggregated metric behavior"]
        meta: dict[str, Any] = {"window_start": start.isoformat(), "window_end": end.isoformat(), "metrics": {}}
        for metric, points in sorted(metrics.items()):
            values = [value for _timestamp, value in points]
            stats = {"count": len(values), "minimum": min(values), "maximum": max(values),
                "mean": sum(values) / len(values), "first": points[-1][1], "last": points[0][1]}
            meta["metrics"][metric] = stats
            lines.append(f"- {metric}: n={stats['count']}, min={stats['minimum']:.4g}, "
                f"mean={stats['mean']:.4g}, max={stats['maximum']:.4g}, "
                f"first={stats['first']:.4g}, last={stats['last']:.4g}")
        source_ref = f"telemetry-summary:{environment}:{service_id}:{start.isoformat()}"
        docs.append(KnowledgeDocument(document_type=KnowledgeType.TELEMETRY_SUMMARY,
            title=f"{service_id} telemetry summary {start.isoformat()}", body="\n".join(lines),
            source_ref=source_ref, source_version=sha256_text(json.dumps(meta, sort_keys=True)),
            service_id=service_id, environment_id=environment, tags=("telemetry-summary",),
            metadata={**meta, "evidence_category": "observed_summary", "raw_events_indexed": False},
            provenance={"table": "events", "aggregation_window_seconds": TELEMETRY_WINDOW_SECONDS,
                "source_event_count": sum(len(values) for values in metrics.values())},
            trust_level=TrustLevel.DERIVED_SUMMARY, observed_at=end))
    return docs


def _make_chunk_rows(document: KnowledgeDocument, version_id: UUID, chunker_version: str):
    chunks = chunk_markdown(document_id=stable_document_id(document.document_type, document.source_ref),
        version_id=version_id, markdown=document.body, chunker_version=chunker_version)
    if not chunks:
        raise ValueError("document generated no indexable text chunks")
    return chunks


def index_documents(session_factory, documents: list[KnowledgeDocument], *, source_name: str,
                    embedder: Embedder | None, chunker_version: str = CHUNKER_VERSION,
                    runbook_refs_present: set[str] | None = None,
                    source_failures: list[tuple[str, Exception, bool]] | None = None) -> dict[str, Any]:
    """Idempotently create document versions/chunks and reuse content-addressed embeddings."""
    if len(documents) > 5000:
        raise ValueError("one indexing run may contain at most 5,000 documents")
    now = utc_now()
    model_version = embedder.model_version if embedder else "unavailable"
    run_id = uuid4()
    prepared: list[dict[str, Any]] = []
    failures: list[tuple[str, Exception, bool]] = list(source_failures or [])
    counts = {"added": 0, "updated": 0, "unchanged": 0}
    with session_factory() as session:
        # Snapshot current versions before doing CPU work. No DB transaction is held
        # while an embedding model loads or processes a batch.
        for document in documents:
            document_id = stable_document_id(document.document_type, document.source_ref)
            digest = content_hash(document)
            try:
                existing_doc = session.get(KnowledgeDocumentRecord, document_id)
                if existing_doc is None:
                    version_number = 1
                    version_id = uuid5(NAMESPACE_URL,
                        f"atlas:knowledge:version:{document_id}:{document.schema_version}:{digest}")
                    counts["added"] += 1
                else:
                    current = session.scalar(select(KnowledgeDocumentVersionRecord).where(
                        KnowledgeDocumentVersionRecord.document_id == document_id,
                        KnowledgeDocumentVersionRecord.state == KnowledgeState.ACTIVE.value))
                    if current and current.content_hash == digest and current.schema_version == document.schema_version:
                        version_id = current.version_id
                        version_number = current.version_number
                        counts["unchanged"] += 1
                    else:
                        prior = session.scalar(select(KnowledgeDocumentVersionRecord).where(
                            KnowledgeDocumentVersionRecord.document_id == document_id,
                            KnowledgeDocumentVersionRecord.content_hash == digest,
                            KnowledgeDocumentVersionRecord.schema_version == document.schema_version))
                        if prior:
                            version_id = prior.version_id
                            version_number = prior.version_number
                        else:
                            version_number = int(session.scalar(select(func.max(
                                KnowledgeDocumentVersionRecord.version_number)).where(
                                    KnowledgeDocumentVersionRecord.document_id == document_id)) or 0) + 1
                            version_id = uuid5(NAMESPACE_URL,
                                f"atlas:knowledge:version:{document_id}:{document.schema_version}:{digest}")
                        counts["updated"] += 1
                chunks = _make_chunk_rows(document, version_id, chunker_version)
                prepared.append({"document": document, "document_id": document_id,
                    "version_id": version_id, "version_number": version_number,
                    "content_hash": digest, "chunks": chunks})
            except Exception as exc:
                failures.append((document.source_ref, exc, isinstance(exc, (OSError, TimeoutError))))
        known_runbooks = runbook_refs_present or set()
        deleted_ids: list[UUID] = []
        # A failed/incomplete source scan cannot distinguish a removed file
        # from an unreadable or unsafe path, so it must never trigger deletion.
        if runbook_refs_present is not None and not failures:
            active_runbooks = session.execute(select(KnowledgeDocumentRecord.document_id,
                KnowledgeDocumentRecord.source_ref).where(
                    KnowledgeDocumentRecord.document_type == KnowledgeType.RUNBOOK.value)).all()
            deleted_ids = [doc_id for doc_id, ref in active_runbooks if ref not in known_runbooks]

        need_hashes = {chunk.embedding_text_hash for item in prepared for chunk in item["chunks"]}
        cached_hashes: set[str] = set()
        if embedder and need_hashes:
            cached_hashes = set(session.scalars(select(KnowledgeEmbeddingRecord.text_hash).where(
                KnowledgeEmbeddingRecord.model_version == model_version,
                KnowledgeEmbeddingRecord.text_hash.in_(need_hashes))).all())

    missing_hashes = sorted(need_hashes - cached_hashes) if embedder else []
    texts_by_hash = {chunk.embedding_text_hash: chunk.embedding_text
        for item in prepared for chunk in item["chunks"]}
    vectors: dict[str, list[float]] = {}
    if embedder:
        try:
            for start in range(0, len(missing_hashes), MAX_EMBED_BATCH):
                hashes = missing_hashes[start:start + MAX_EMBED_BATCH]
                encoded = embedder.embed([texts_by_hash[digest] for digest in hashes])
                from atlas.knowledge.embedding import validate_vectors
                checked = validate_vectors(encoded)
                if len(checked) != len(hashes):
                    raise ValueError("embedding provider returned the wrong number of vectors")
                vectors.update(zip(hashes, checked))
        except Exception as exc:
            failures.extend((item["document"].source_ref, exc, True) for item in prepared
                if any(chunk.embedding_text_hash in missing_hashes for chunk in item["chunks"]))
            vectors.clear()

    manifest_items = sorted((item["document_id"].hex, item["content_hash"]) for item in prepared)
    manifest_hash = hashlib.sha256(json.dumps(manifest_items, separators=(",", ":")).encode()).hexdigest()
    with session_factory() as session, session.begin():
        run = KnowledgeIngestionRunRecord(run_id=run_id, source_name=source_name,
            status="partial" if failures else "complete", started_at=now, finished_at=utc_now(),
            documents_seen=len(documents), documents_added=counts["added"],
            documents_updated=counts["updated"], documents_unchanged=counts["unchanged"],
            failed_count=len(failures), manifest_sha256=manifest_hash,
            chunker_version=chunker_version, embedding_model_version=model_version)
        session.add(run)
        session.flush()
        for ref, exc, retryable in failures:
            session.add(KnowledgeIngestionFailureRecord(failure_id=uuid4(), run_id=run_id,
                source_ref=ref, error_type=type(exc).__name__,
                error_message=redact_secrets(str(exc))[:512], retryable=retryable))
        for item in prepared:
            document = item["document"]
            docrow = session.get(KnowledgeDocumentRecord, item["document_id"])
            if docrow is None:
                docrow = KnowledgeDocumentRecord(document_id=item["document_id"],
                    document_type=document.document_type.value, source_ref=document.source_ref,
                    created_at=document.source_created_at or now)
                session.add(docrow)
                session.flush()
            versions = session.scalars(select(KnowledgeDocumentVersionRecord).where(
                KnowledgeDocumentVersionRecord.document_id == item["document_id"],
                KnowledgeDocumentVersionRecord.state == KnowledgeState.ACTIVE.value)).all()
            for old in versions:
                if old.version_id != item["version_id"]:
                    old.state = KnowledgeState.SUPERSEDED.value
            session.flush()
            version = session.get(KnowledgeDocumentVersionRecord, item["version_id"])
            if version is None:
                document = item["document"]
                version = KnowledgeDocumentVersionRecord(version_id=item["version_id"],
                    document_id=item["document_id"], version_number=item["version_number"],
                    schema_version=document.schema_version, title=redact_secrets(document.title)[:240],
                    body=redact_secrets(document.body), service_id=document.service_id,
                    environment_id=document.environment_id, incident_family=document.incident_family,
                    severity=document.severity, tags_json=list(document.tags),
                    metadata_json=document.metadata, source_version=document.source_version,
                    content_hash=item["content_hash"], source_created_at=document.source_created_at,
                    source_updated_at=document.source_updated_at, observed_at=document.observed_at,
                    ingested_at=now, trust_level=document.trust_level.value,
                    provenance_json=document.provenance, state=KnowledgeState.ACTIVE.value)
                session.add(version)
            else:
                version.state = KnowledgeState.ACTIVE.value
                version.ingested_at = now
            session.flush()
            for chunk in item["chunks"]:
                key = (item["version_id"], chunker_version, chunk.chunk_index)
                row = session.scalar(select(KnowledgeChunkRecord).where(
                    KnowledgeChunkRecord.version_id == key[0],
                    KnowledgeChunkRecord.chunker_version == key[1],
                    KnowledgeChunkRecord.chunk_index == key[2]))
                if row is None:
                    row = KnowledgeChunkRecord(chunk_id=chunk.chunk_id,
                        version_id=item["version_id"], chunker_version=chunker_version,
                        chunk_index=chunk.chunk_index, content=chunk.content,
                        section_path=list(chunk.section_path), content_hash=chunk.content_hash)
                    session.add(row)
                    session.flush()
                    if session.bind.dialect.name == "postgresql":
                        session.execute(text("UPDATE knowledge_chunks SET search_vector=to_tsvector('english', :body) WHERE chunk_id=:chunk_id"),
                            {"body": chunk.content, "chunk_id": chunk.chunk_id})
                if embedder and chunk.embedding_text_hash in (cached_hashes | set(vectors)):
                    cache = session.get(KnowledgeEmbeddingRecord, (model_version, chunk.embedding_text_hash))
                    if cache is None and chunk.embedding_text_hash in vectors:
                        cache = KnowledgeEmbeddingRecord(model_version=model_version,
                            text_hash=chunk.embedding_text_hash, dimensions=384,
                            embedding=vectors[chunk.embedding_text_hash], created_at=now)
                        session.add(cache)
                        session.flush()
                    if cache:
                        row.embedding_model_version = model_version
                        row.embedding_text_hash = chunk.embedding_text_hash
        for document_id in deleted_ids:
            active = session.scalars(select(KnowledgeDocumentVersionRecord).where(
                KnowledgeDocumentVersionRecord.document_id == document_id,
                KnowledgeDocumentVersionRecord.state == KnowledgeState.ACTIVE.value)).all()
            for version in active:
                version.state = KnowledgeState.DELETED.value
        run.status = "partial" if failures else "complete"
    return {"run_id": str(run_id), "status": "partial" if failures else "complete",
        "documents_seen": len(documents), "documents_added": counts["added"],
        "documents_updated": counts["updated"], "documents_unchanged": counts["unchanged"],
        "chunks_considered": sum(len(item["chunks"]) for item in prepared),
        "embeddings_created": len(vectors), "failures": len(failures),
        "embedding_model_version": model_version, "chunker_version": chunker_version,
        "manifest_sha256": manifest_hash}


def collect_all_documents(session: Session, runbook_directory: str | Path, *,
                          telemetry_lookback_hours: int = TELEMETRY_LOOKBACK_HOURS):
    runbooks, present_refs, failures = read_runbooks(runbook_directory)
    docs = runbooks + collect_service_documents(session) + collect_change_documents(session)
    docs += collect_historical_incidents(session)
    docs += collect_telemetry_summaries(session, lookback_hours=telemetry_lookback_hours)
    return docs, present_refs, failures
