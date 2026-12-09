from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select

from atlas.knowledge.chunking import MAX_CHUNK_CHARS, chunk_markdown
from atlas.knowledge.embedding import DeterministicFakeEmbedder
from atlas.knowledge.evaluation import evaluate_retrieval, retrieval_metrics
from atlas.knowledge.indexing import index_documents, read_runbooks
from atlas.knowledge.retrieval import KnowledgeRetriever
from atlas.knowledge.schemas import (KnowledgeDocument, KnowledgeType, RetrievalMode,
    RetrievalQuery, TrustLevel)
from atlas.persistence.models import (KnowledgeChunkRecord, KnowledgeDocumentRecord,
    KnowledgeDocumentVersionRecord, KnowledgeEmbeddingRecord,
    KnowledgeIngestionFailureRecord, KnowledgeIngestionRunRecord)


def _runbooks():
    return read_runbooks(Path(__file__).parents[1] / "knowledge" / "runbooks")


def _document(body: str) -> KnowledgeDocument:
    return KnowledgeDocument(document_type=KnowledgeType.RUNBOOK, title="Test runbook",
        body=body, source_ref="runbook:test.md", source_version="v1", service_id="checkout",
        incident_family="resource_saturation", trust_level=TrustLevel.MAINTAINED,
        provenance={"kind": "test"})


def test_chunking_is_bounded_repeatable_and_redacts_secrets():
    doc_id, version_id = uuid4(), uuid4()
    body = "# Operations\n\n" + ("Review pool saturation and latency. " * 100)
    first = chunk_markdown(doc_id, version_id, body + "\n\napi_key=do-not-index")
    second = chunk_markdown(doc_id, version_id, body + "\n\napi_key=do-not-index")
    assert [chunk.chunk_id for chunk in first] == [chunk.chunk_id for chunk in second]
    assert all(len(chunk.content) <= MAX_CHUNK_CHARS for chunk in first)
    assert all("do-not-index" not in chunk.content for chunk in first)
    assert all(chunk.section_path == ("Operations",) for chunk in first)


def test_index_is_idempotent_and_reuses_embeddings(database):
    _engine, sessions = database
    embedder = DeterministicFakeEmbedder()
    docs, refs, failures = _runbooks()
    assert not failures
    first = index_documents(sessions, docs, source_name="test", embedder=embedder,
        runbook_refs_present=refs)
    second = index_documents(sessions, docs, source_name="test", embedder=embedder,
        runbook_refs_present=refs)
    assert first["documents_added"] == len(docs)
    assert second["documents_unchanged"] == len(docs)
    assert second["embeddings_created"] == 0
    with sessions() as session:
        assert session.scalar(select(KnowledgeDocumentRecord).where(
            KnowledgeDocumentRecord.source_ref == "runbook:database-unavailable.md"))
        assert session.scalar(select(KnowledgeEmbeddingRecord))
        assert session.scalar(select(KnowledgeIngestionRunRecord).order_by(
            KnowledgeIngestionRunRecord.started_at.desc()))


def test_changed_and_removed_runbook_versions_are_retained_but_not_active(database):
    _engine, sessions = database
    docs, refs, _ = _runbooks()
    embedder = DeterministicFakeEmbedder()
    index_documents(sessions, docs, source_name="seed", embedder=embedder,
        runbook_refs_present=refs)
    changed = [doc.model_copy(update={"body": doc.body + "\n\n## New note\nReview the service graph."})
        if doc.source_ref == "runbook:database-unavailable.md" else doc for doc in docs]
    index_documents(sessions, changed, source_name="update", embedder=embedder,
        runbook_refs_present=refs)
    with sessions() as session:
        versions = session.scalars(select(KnowledgeDocumentVersionRecord).join(
            KnowledgeDocumentRecord).where(KnowledgeDocumentRecord.source_ref ==
                "runbook:database-unavailable.md")).all()
        assert sorted(version.state for version in versions) == ["active", "superseded"]
    remaining = refs - {"runbook:database-unavailable.md"}
    index_documents(sessions, [doc for doc in changed if doc.source_ref in remaining],
        source_name="delete", embedder=embedder, runbook_refs_present=remaining)
    with sessions() as session:
        states = session.scalars(select(KnowledgeDocumentVersionRecord.state).join(
            KnowledgeDocumentRecord).where(KnowledgeDocumentRecord.source_ref ==
                "runbook:database-unavailable.md")).all()
        assert set(states) == {"deleted", "superseded"}
        assert session.scalar(select(KnowledgeChunkRecord)) is not None


def test_retrieval_filters_provenance_and_hybrid_fallback(database):
    _engine, sessions = database
    docs, refs, _ = _runbooks()
    index_documents(sessions, docs, source_name="seed", embedder=DeterministicFakeEmbedder(),
        runbook_refs_present=refs)
    with sessions() as session:
        response = KnowledgeRetriever(session, DeterministicFakeEmbedder()).retrieve(
            RetrievalQuery(query_text="database availability errors dependent services",
                service_ids=("database",), result_count=5), mode=RetrievalMode.HYBRID)
        assert response.backend == "sqlite_scan_fallback"
        assert response.hits
        assert all(hit.source_ref and hit.source_hash and "#chunk=" in hit.citation
            for hit in response.hits)
        assert all(hit.state.value == "active" for hit in response.hits)
        filtered = KnowledgeRetriever(session, None).retrieve(
            RetrievalQuery(query_text="database unavailable", document_types=(KnowledgeType.RUNBOOK,),
                result_count=5), mode=RetrievalMode.HYBRID)
        assert filtered.degraded
        assert filtered.hits


def test_bad_runbook_is_reported_and_failure_persisted(database, tmp_path):
    _engine, sessions = database
    existing, existing_refs, _ = _runbooks()
    index_documents(sessions, existing, source_name="seed", embedder=DeterministicFakeEmbedder(),
        runbook_refs_present=existing_refs)
    (tmp_path / "broken.md").write_text("---\ninvalid key: value\n---\nbody", encoding="utf-8")
    docs, refs, failures = read_runbooks(tmp_path)
    assert not docs and refs == {"runbook:broken.md"} and failures
    result = index_documents(sessions, docs, source_name="bad-runbook", embedder=None,
        runbook_refs_present=refs,
        source_failures=[(ref, error, False) for ref, error in failures])
    assert result["status"] == "partial"
    with sessions() as session:
        failure = session.scalar(select(KnowledgeIngestionFailureRecord))
        assert failure.source_ref == "runbook:broken.md"
        assert failure.retryable is False
        assert session.scalar(select(KnowledgeDocumentVersionRecord).where(
            KnowledgeDocumentVersionRecord.state == "active")) is not None


def test_metrics_and_fixed_benchmark_are_serializable(database):
    _engine, sessions = database
    docs, refs, _ = _runbooks()
    index_documents(sessions, docs, source_name="seed", embedder=DeterministicFakeEmbedder(),
        runbook_refs_present=refs)
    metrics = retrieval_metrics({"a", "b"}, ["b", "x", "a"], {"a": 2, "b": 1}, 2)
    assert metrics["recall@2"] == 0.5
    assert metrics["mrr"] == 1.0
    report = evaluate_retrieval(sessions, DeterministicFakeEmbedder(), k=3)
    assert report["independent_scenarios"] == 5
    assert report["corpus_chunk_count"] > 0
    assert report["metrics_by_mode"]["lexical"]["query_count"] == 6
    assert report["metrics_by_mode"]["lexical"]["no_result_correct"] == 1


def test_knowledge_schema_requires_utc_timestamp():
    with pytest.raises(ValueError, match="UTC"):
        KnowledgeDocument(document_type=KnowledgeType.RUNBOOK, title="Test", body="# Test",
            source_ref="runbook:test.md", source_version="v1", trust_level=TrustLevel.MAINTAINED,
            observed_at=datetime.now())
