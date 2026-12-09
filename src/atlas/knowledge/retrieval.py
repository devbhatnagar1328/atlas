"""Structured filters, PostgreSQL FTS, pgvector, and reciprocal-rank fusion."""
from __future__ import annotations

import math
import re
from collections import Counter
from typing import Any

from sqlalchemy import and_, func, or_, select
from sqlalchemy.orm import Session
from opentelemetry import trace

from atlas.knowledge import CHUNKER_VERSION
from atlas.knowledge.embedding import Embedder, validate_vectors
from atlas.knowledge.schemas import (KnowledgeState, RetrievalHit, RetrievalMode,
    RetrievalQuery, RetrievalResponse)
from atlas.persistence.models import (KnowledgeChunkRecord, KnowledgeDocumentRecord,
    KnowledgeDocumentVersionRecord, KnowledgeEmbeddingRecord)
from atlas.metrics import investigation_metrics
from atlas.telemetry import traced

BM25_K1 = 1.2
BM25_B = .75
RRF_K = 60
MAX_RETRIEVAL_SCAN = 5000
# Conservative no-answer gate for the local BGE model; fixed benchmark includes
# an intentionally unrelated query to guard against returning arbitrary context.
MIN_VECTOR_SIMILARITY = .55
TOKEN_RE = re.compile(r"[a-z0-9_]+", re.IGNORECASE)


def _base_statement(query: RetrievalQuery, *, include_superseded: bool,
                    chunker_version: str = CHUNKER_VERSION):
    statement = select(KnowledgeDocumentRecord, KnowledgeDocumentVersionRecord,
        KnowledgeChunkRecord).join(KnowledgeDocumentVersionRecord,
        KnowledgeDocumentVersionRecord.document_id == KnowledgeDocumentRecord.document_id
    ).join(KnowledgeChunkRecord,
        KnowledgeChunkRecord.version_id == KnowledgeDocumentVersionRecord.version_id
    ).where(KnowledgeChunkRecord.chunker_version == chunker_version)
    states = (KnowledgeState.ACTIVE.value, KnowledgeState.SUPERSEDED.value) if include_superseded else (KnowledgeState.ACTIVE.value,)
    statement = statement.where(KnowledgeDocumentVersionRecord.state.in_(states))
    if query.document_types:
        statement = statement.where(KnowledgeDocumentRecord.document_type.in_([x.value for x in query.document_types]))
    if query.service_ids:
        statement = statement.where(or_(KnowledgeDocumentVersionRecord.service_id.in_(query.service_ids),
            KnowledgeDocumentVersionRecord.service_id.is_(None)))
    if query.environment_id:
        statement = statement.where(or_(KnowledgeDocumentVersionRecord.environment_id == query.environment_id,
            KnowledgeDocumentVersionRecord.environment_id.is_(None)))
    if query.incident_family:
        statement = statement.where(or_(KnowledgeDocumentVersionRecord.incident_family == query.incident_family,
            KnowledgeDocumentVersionRecord.incident_family.is_(None)))
    if query.time_start:
        statement = statement.where(or_(KnowledgeDocumentVersionRecord.observed_at.is_(None),
            KnowledgeDocumentVersionRecord.observed_at >= query.time_start))
    if query.time_end:
        statement = statement.where(or_(KnowledgeDocumentVersionRecord.observed_at.is_(None),
            KnowledgeDocumentVersionRecord.observed_at <= query.time_end))
    return statement


def _tokens(text: str) -> list[str]:
    return [token.lower() for token in TOKEN_RE.findall(text)]


def _sqlite_bm25(rows, query_text: str, limit: int):
    query_terms = _tokens(query_text)
    docs = []
    for document, version, chunk in rows:
        searchable = f"{version.title} {' '.join(chunk.section_path or [])} {chunk.content}"
        tokens = _tokens(searchable)
        if tokens:
            docs.append((document, version, chunk, tokens, Counter(tokens)))
    if not docs or not query_terms:
        return []
    count = len(docs)
    avg_len = sum(len(entry[3]) for entry in docs) / count or 1.
    doc_freq = {term: sum(term in entry[4] for entry in docs) for term in set(query_terms)}
    ranked = []
    for document, version, chunk, tokens, frequencies in docs:
        score = 0.
        length = len(tokens)
        for term in query_terms:
            tf = frequencies.get(term, 0)
            if not tf:
                continue
            df = doc_freq.get(term, 0)
            idf = math.log(1 + (count - df + .5) / (df + .5))
            denominator = tf + BM25_K1 * (1 - BM25_B + BM25_B * length / avg_len)
            score += idf * tf * (BM25_K1 + 1) / denominator
        if score > 0:
            ranked.append((document, version, chunk, score))
    return sorted(ranked, key=lambda item: (-item[3], str(item[2].chunk_id)))[:limit]


def _lexical(session: Session, query: RetrievalQuery, limit: int, chunker_version: str):
    base = _base_statement(query, include_superseded=query.include_superseded,
        chunker_version=chunker_version)
    if session.bind.dialect.name == "postgresql":
        tsquery = func.websearch_to_tsquery("english", query.query_text)
        rank = func.ts_rank_cd(KnowledgeChunkRecord.search_vector, tsquery)
        statement = base.where(KnowledgeChunkRecord.search_vector.op("@@")(tsquery))
        statement = statement.add_columns(rank.label("lexical_score")).order_by(rank.desc(),
            KnowledgeChunkRecord.chunk_id).limit(limit)
        return [(doc, version, chunk, float(score)) for doc, version, chunk, score
                in session.execute(statement).all()]
    rows = session.execute(base.order_by(KnowledgeDocumentVersionRecord.ingested_at.desc(),
        KnowledgeChunkRecord.chunk_id).limit(MAX_RETRIEVAL_SCAN)).all()
    return _sqlite_bm25(rows, query.query_text, limit)


def _cosine_distance(left: list[float], right: list[float]) -> float:
    dot = sum(a * b for a, b in zip(left, right))
    left_norm = math.sqrt(sum(a * a for a in left)) or 1.
    right_norm = math.sqrt(sum(b * b for b in right)) or 1.
    return 1. - dot / (left_norm * right_norm)


def _vector(session: Session, query: RetrievalQuery, embedder: Embedder, limit: int,
            chunker_version: str):
    vector = validate_vectors([embedder.embed_query(query.query_text)], dimensions=embedder.dimensions)[0]
    base = _base_statement(query, include_superseded=query.include_superseded,
        chunker_version=chunker_version).where(
        KnowledgeChunkRecord.embedding_model_version == embedder.model_version,
        KnowledgeChunkRecord.embedding_text_hash.is_not(None))
    if session.bind.dialect.name == "postgresql":
        distance = KnowledgeEmbeddingRecord.embedding.cosine_distance(vector)
        statement = base.join(KnowledgeEmbeddingRecord, and_(
            KnowledgeEmbeddingRecord.model_version == KnowledgeChunkRecord.embedding_model_version,
            KnowledgeEmbeddingRecord.text_hash == KnowledgeChunkRecord.embedding_text_hash))
        statement = statement.add_columns(distance.label("distance")).order_by(distance,
            KnowledgeChunkRecord.chunk_id).limit(limit)
        rows = [(doc, version, chunk, float(distance)) for doc, version, chunk, distance
                in session.execute(statement).all()]
    else:
        statement = base.join(KnowledgeEmbeddingRecord, and_(
            KnowledgeEmbeddingRecord.model_version == KnowledgeChunkRecord.embedding_model_version,
            KnowledgeEmbeddingRecord.text_hash == KnowledgeChunkRecord.embedding_text_hash))
        candidates = session.execute(statement.add_columns(KnowledgeEmbeddingRecord.embedding)
            .limit(MAX_RETRIEVAL_SCAN)).all()
        rows = [(doc, version, chunk, _cosine_distance(vector, embedding))
                for doc, version, chunk, embedding in candidates]
        rows.sort(key=lambda item: (item[3], str(item[2].chunk_id)))
        rows = rows[:limit]
    # A bounded similarity floor makes empty-corpus/no-match behavior explicit;
    # pgvector distance is cosine distance, so lower is more similar.
    return [row for row in rows if 1. - row[3] >= MIN_VECTOR_SIMILARITY]


def _evidence_category(document, version) -> str:
    explicit = (version.metadata_json or {}).get("evidence_category")
    if explicit:
        return str(explicit)
    return {
        "runbook": "operational_recommendation",
        "service_documentation": "service_metadata",
        "change_record": "source_record",
        "historical_incident": "historical_fact_unconfirmed_cause",
        "telemetry_summary": "observed_summary",
    }.get(document.document_type, "unclassified")


def _hit(row, mode: RetrievalMode, rank: int, *, lexical_rank=None,
         vector_rank=None, score=None, lexical_score=None, vector_distance=None) -> RetrievalHit:
    document, version, chunk = row
    section_path = tuple(chunk.section_path or ())
    section = " > ".join(section_path)
    citation = f"{document.source_ref}@{version.content_hash[:12]}#chunk={chunk.chunk_index}"
    return RetrievalHit(document_id=document.document_id, version_id=version.version_id,
        chunk_id=chunk.chunk_id, title=version.title, source_type=document.document_type,
        excerpt=chunk.content[:1200], section_path=section_path, source_ref=document.source_ref,
        source_version=version.source_version, source_hash=version.content_hash,
        state=version.state, trust_level=version.trust_level,
        evidence_category=_evidence_category(document, version), citation=citation,
        retrieval_method=mode, rank=rank, lexical_rank=lexical_rank,
        vector_rank=vector_rank, rrf_score=score, lexical_score=lexical_score,
        vector_distance=vector_distance)


class KnowledgeRetriever:
    """Typed retrieval interface with an explicitly identified SQLite test fallback."""
    def __init__(self, session: Session, embedder: Embedder | None,
                 *, chunker_version: str = CHUNKER_VERSION, rrf_k: int = RRF_K):
        self.session = session
        self.embedder = embedder
        self.chunker_version = chunker_version
        self.rrf_k = rrf_k

    @traced("knowledge.retrieve", "atlas.knowledge")
    def retrieve(self, query: RetrievalQuery, *, mode: RetrievalMode = RetrievalMode.HYBRID) -> RetrievalResponse:
        investigation_metrics.increment("atlas_retrieval_requests_total")
        trace.get_current_span().set_attribute("atlas.retrieval.mode", mode.value)
        backend = "postgresql+pgvector" if self.session.bind.dialect.name == "postgresql" else "sqlite_scan_fallback"
        lexical_rows = []
        vector_rows = []
        degraded_reason = None
        if mode in (RetrievalMode.LEXICAL, RetrievalMode.HYBRID):
            try:
                lexical_rows = _lexical(self.session, query, max(query.result_count * 5, 20),
                    self.chunker_version)
            except Exception as exc:
                if mode == RetrievalMode.LEXICAL:
                    investigation_metrics.increment("atlas_retrieval_failures_total")
                    return RetrievalResponse(mode=mode, backend=backend, degraded=True,
                        degraded_reason=f"lexical search unavailable: {type(exc).__name__}", hits=())
                degraded_reason = f"lexical search unavailable: {type(exc).__name__}"
        if mode in (RetrievalMode.VECTOR, RetrievalMode.HYBRID):
            if self.embedder is None:
                degraded_reason = degraded_reason or "embedding model unavailable; vector results omitted"
            else:
                try:
                    vector_rows = _vector(self.session, query, self.embedder,
                        max(query.result_count * 5, 20), self.chunker_version)
                except Exception as exc:
                    degraded_reason = degraded_reason or f"vector search unavailable: {type(exc).__name__}"

        if mode == RetrievalMode.LEXICAL:
            hits = [_hit((doc, version, chunk), mode, rank,
                lexical_rank=rank, lexical_score=score)
                for rank, (doc, version, chunk, score) in enumerate(lexical_rows[:query.result_count], 1)]
        elif mode == RetrievalMode.VECTOR:
            hits = [_hit((doc, version, chunk), mode, rank,
                vector_rank=rank, vector_distance=distance)
                for rank, (doc, version, chunk, distance) in enumerate(vector_rows[:query.result_count], 1)]
        else:
            fused: dict[Any, dict[str, Any]] = {}
            for rank, (doc, version, chunk, score) in enumerate(lexical_rows, 1):
                fused[chunk.chunk_id] = {"row": (doc, version, chunk), "lexical_rank": rank,
                    "vector_rank": None, "lexical_score": score, "vector_distance": None,
                    "rrf": 1. / (self.rrf_k + rank)}
            for rank, (doc, version, chunk, distance) in enumerate(vector_rows, 1):
                entry = fused.setdefault(chunk.chunk_id, {"row": (doc, version, chunk),
                    "lexical_rank": None, "vector_rank": None, "lexical_score": None,
                    "vector_distance": None, "rrf": 0.})
                entry["vector_rank"], entry["vector_distance"] = rank, distance
                entry["rrf"] += 1. / (self.rrf_k + rank)
            ranked = sorted(fused.values(), key=lambda item: (-item["rrf"], str(item["row"][2].chunk_id)))
            hits = [_hit(entry["row"], mode, rank, lexical_rank=entry["lexical_rank"],
                vector_rank=entry["vector_rank"], score=entry["rrf"],
                lexical_score=entry["lexical_score"], vector_distance=entry["vector_distance"])
                for rank, entry in enumerate(ranked[:query.result_count], 1)]
        investigation_metrics.increment("atlas_retrieval_results_total", len(hits))
        if not hits:
            investigation_metrics.increment("atlas_retrieval_no_answer_total")
        if degraded_reason:
            investigation_metrics.increment("atlas_retrieval_degraded_total")
        return RetrievalResponse(mode=mode, backend=backend,
            degraded=degraded_reason is not None, degraded_reason=degraded_reason, hits=tuple(hits))
