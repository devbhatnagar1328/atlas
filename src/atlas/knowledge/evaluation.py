"""Versioned fixed retrieval benchmark; relevance labels are never ranking inputs."""
from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select

from atlas.knowledge import CHUNKER_VERSION, DOCUMENT_SCHEMA_VERSION
from atlas.knowledge.embedding import Embedder
from atlas.knowledge.retrieval import (MIN_VECTOR_SIMILARITY, KnowledgeRetriever,
    RRF_K)
from atlas.knowledge.schemas import (KnowledgeType, RetrievalMode, RetrievalQuery)
from atlas.persistence.models import (KnowledgeChunkRecord, KnowledgeDocumentRecord,
    KnowledgeDocumentVersionRecord)

QUERY_SET_VERSION = "atlas-knowledge-queries.v1"
BENCHMARK_QUERIES = (
    {"query_id": "database-unavailable", "query_text": "database unavailable and dependent service errors",
     "source_ref": "runbook:database-unavailable.md", "section": "Symptoms", "service": "database",
     "family": "dependency_failure", "types": ["runbook"], "grade": 2},
    {"query_id": "deployment-regression", "query_text": "latency and errors after a recent inventory deployment",
     "source_ref": "runbook:deployment-regression.md", "section": "Diagnosis", "service": "inventory",
     "family": "deployment_regression", "types": ["runbook"], "grade": 2},
    {"query_id": "queue-backlog", "query_text": "notification queue depth growing and workers not draining",
     "source_ref": "runbook:queue-backlog.md", "section": "Diagnosis", "service": "notifications",
     "family": "queue_backlog_failure", "types": ["runbook"], "grade": 2},
    {"query_id": "resource-saturation", "query_text": "high cpu resource saturation with latency increase",
     "source_ref": "runbook:resource-saturation.md", "section": "Diagnosis", "service": "checkout",
     "family": "resource_saturation", "types": ["runbook"], "grade": 2},
    {"query_id": "traffic-spike", "query_text": "request volume surge, queue depth, and latency",
     "source_ref": "runbook:traffic-spike.md", "section": "Diagnosis", "service": "checkout",
     "family": "traffic_spike", "types": ["runbook"], "grade": 2},
    {"query_id": "no-matching-knowledge", "query_text": "satellite launch employee payroll contract",
     "source_ref": None, "section": None, "service": None, "family": None,
     "types": [], "grade": 0},
)


def _dcg(grades: list[int]) -> float:
    return sum((2 ** grade - 1) / math.log2(index + 2)
               for index, grade in enumerate(grades))


def retrieval_metrics(relevant_ids: set[str], ranked_ids: list[str], grades: dict[str, int], k: int) -> dict[str, Any]:
    top = ranked_ids[:k]
    relevant_count = sum(item in relevant_ids for item in top)
    recall = relevant_count / len(relevant_ids) if relevant_ids else None
    precision = relevant_count / k if relevant_ids else None
    reciprocal_rank = next((1. / (index + 1) for index, item in enumerate(ranked_ids)
                            if item in relevant_ids), 0.) if relevant_ids else None
    observed_grades = [grades.get(item, 0) for item in top]
    ideal_grades = sorted(grades.values(), reverse=True)[:k]
    ideal = _dcg(ideal_grades)
    ndcg = _dcg(observed_grades) / ideal if ideal else None
    return {f"recall@{k}": recall, f"precision@{k}": precision,
        "mrr": reciprocal_rank, f"ndcg@{k}": ndcg,
        "relevant_in_top_k": relevant_count}


def _ground_truth_chunks(session, case: dict[str, Any], chunker_version: str) -> tuple[set[str], dict[str, int], set[str]]:
    if case["source_ref"] is None:
        return set(), {}, set()
    result = session.execute(select(KnowledgeDocumentRecord, KnowledgeDocumentVersionRecord,
        KnowledgeChunkRecord).join(KnowledgeDocumentVersionRecord,
        KnowledgeDocumentVersionRecord.document_id == KnowledgeDocumentRecord.document_id
    ).join(KnowledgeChunkRecord,
        KnowledgeChunkRecord.version_id == KnowledgeDocumentVersionRecord.version_id
    ).where(KnowledgeDocumentRecord.source_ref == case["source_ref"],
        KnowledgeDocumentVersionRecord.state == "active",
        KnowledgeChunkRecord.chunker_version == chunker_version)).all()
    all_doc_chunks = {str(chunk.chunk_id) for _doc, _version, chunk in result}
    expected = {str(chunk.chunk_id) for _doc, _version, chunk in result
        if any(case["section"].lower() in section.lower() for section in (chunk.section_path or []))}
    if not expected and result:
        # If the configured chunker groups a small document differently, use its
        # stable source document as relevance; do not tune the ranker to a miss.
        expected = all_doc_chunks
    return expected, {chunk_id: case["grade"] for chunk_id in expected}, all_doc_chunks


def evaluate_retrieval(session_factory, embedder: Embedder | None, *, k: int = 5,
                       chunker_version: str = CHUNKER_VERSION) -> dict[str, Any]:
    per_mode: dict[str, dict[str, Any]] = {}
    query_details: dict[str, Any] = {}
    all_returned: dict[str, int] = {}
    traceable = total_hits = superseded_hits = 0
    with session_factory() as session:
        corpus_rows = session.execute(select(KnowledgeDocumentRecord.document_type,
            KnowledgeDocumentRecord.source_ref, KnowledgeDocumentVersionRecord.content_hash,
            KnowledgeDocumentVersionRecord.state, KnowledgeChunkRecord.chunk_id,
            KnowledgeChunkRecord.chunk_index).join(
            KnowledgeDocumentVersionRecord,
            KnowledgeDocumentVersionRecord.document_id == KnowledgeDocumentRecord.document_id
        ).join(KnowledgeChunkRecord,
            KnowledgeChunkRecord.version_id == KnowledgeDocumentVersionRecord.version_id
        ).where(KnowledgeChunkRecord.chunker_version == chunker_version)).all()
        corpus_manifest = [{"type": row[0], "source_ref": row[1], "content_hash": row[2],
            "state": row[3], "chunk_id": str(row[4]), "chunk_index": row[5]} for row in corpus_rows]
        citation_index = {(row["chunk_id"], row["source_ref"], row["content_hash"], row["state"]):
            f"{row['source_ref']}@{row['content_hash'][:12]}#chunk={row['chunk_index']}"
            for row in corpus_manifest}
        corpus_hash = hashlib.sha256(json.dumps(corpus_manifest, sort_keys=True,
            separators=(",", ":")).encode()).hexdigest()
        model_versions = sorted(set(session.scalars(select(
            KnowledgeChunkRecord.embedding_model_version).where(
                KnowledgeChunkRecord.embedding_model_version.is_not(None))).all()))
        retriever = KnowledgeRetriever(session, embedder, chunker_version=chunker_version)
        for mode in (RetrievalMode.LEXICAL, RetrievalMode.VECTOR, RetrievalMode.HYBRID):
            scores = []
            coverage_by_type = {kind.value: 0 for kind in KnowledgeType}
            query_details[mode.value] = {}
            all_returned[mode.value] = 0
            for case in BENCHMARK_QUERIES:
                relevant, grades, _document_chunks = _ground_truth_chunks(session, case, chunker_version)
                query = RetrievalQuery(query_text=case["query_text"],
                    service_ids=(case["service"],) if case["service"] else (),
                    incident_family=case["family"],
                    document_types=tuple(KnowledgeType(item) for item in case["types"]),
                    result_count=k)
                response = retriever.retrieve(query, mode=mode)
                ids = [str(hit.chunk_id) for hit in response.hits]
                metrics = retrieval_metrics(relevant, ids, grades, k)
                metrics.update({"expected_chunk_ids": sorted(relevant), "returned_chunk_ids": ids,
                    "no_result_expected": not relevant,
                    "no_result_correct": not relevant and not response.hits,
                    "degraded": response.degraded})
                query_details[mode.value][case["query_id"]] = metrics
                if relevant:
                    scores.append(metrics)
                all_returned[mode.value] += len(response.hits)
                for hit in response.hits:
                    total_hits += 1
                    expected_citation = citation_index.get((str(hit.chunk_id), hit.source_ref,
                        hit.source_hash, hit.state.value))
                    traceable += hit.citation == expected_citation and expected_citation is not None
                    superseded_hits += hit.state != "active"
                    coverage_by_type[hit.source_type.value] += 1
            numeric_fields = (f"recall@{k}", f"precision@{k}", "mrr", f"ndcg@{k}")
            per_mode[mode.value] = {field: (sum(float(row[field]) for row in scores if row[field] is not None) /
                max(1, sum(row[field] is not None for row in scores))) for field in numeric_fields}
            per_mode[mode.value].update({"evaluated_relevant_queries": len(scores),
                "query_count": len(BENCHMARK_QUERIES), "returned_hit_count": all_returned[mode.value],
                "no_result_queries": sum(row["no_result_expected"] for row in query_details[mode.value].values()),
                "no_result_correct": sum(row["no_result_correct"] for row in query_details[mode.value].values()),
                "coverage_by_document_type": coverage_by_type})
    return {"benchmark_version": QUERY_SET_VERSION, "document_schema_version": DOCUMENT_SCHEMA_VERSION,
        "chunker_version": chunker_version, "embedding_models_indexed": model_versions,
        "evaluation_embedder": getattr(embedder, "model_version", None), "top_k": k,
        "rrf_k": RRF_K, "minimum_vector_similarity": MIN_VECTOR_SIMILARITY,
        "corpus_hash": corpus_hash, "corpus_chunk_count": len(corpus_manifest),
        "independent_scenarios": 5, "limitations": "Small fixed runbook-focused query set; metrics are a reproducibility check, not evidence of broad production retrieval quality.",
        "citation_traceability": traceable / total_hits if total_hits else None,
        "superseded_document_leakage": superseded_hits,
        "metrics_by_mode": per_mode, "queries": query_details}
