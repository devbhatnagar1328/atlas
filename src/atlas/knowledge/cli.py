"""Local command-line interface for knowledge ingestion and retrieval."""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime
from pathlib import Path
from typing import Any

from sqlalchemy import func, select

from atlas.knowledge.embedding import FastEmbedProvider
from atlas.knowledge.evaluation import evaluate_retrieval
from atlas.knowledge.indexing import (collect_all_documents, index_documents,
    read_runbooks)
from atlas.knowledge.retrieval import KnowledgeRetriever
from atlas.knowledge.schemas import KnowledgeType, RetrievalMode, RetrievalQuery
from atlas.persistence.db import make_engine, make_session_factory
from atlas.persistence.models import (Base, KnowledgeDocumentRecord,
    KnowledgeDocumentVersionRecord, KnowledgeChunkRecord)
from atlas.persistence.repository import seed_service_catalog
from atlas.settings import Settings


def _time(value: str | None) -> datetime | None:
    if value is None:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset().total_seconds() != 0:
        raise argparse.ArgumentTypeError("timestamps must include a UTC offset, for example Z")
    return parsed


def _print(payload: Any) -> None:
    print(json.dumps(payload, indent=2, sort_keys=True, default=str))


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="atlas-knowledge")
    parser.add_argument("command", choices=("ingest-runbooks", "ingest-all", "reindex", "query", "evaluate", "stats"))
    parser.add_argument("--database-url", default=os.getenv("ATLAS_DATABASE_URL", Settings().database_url))
    parser.add_argument("--runbook-directory", default="knowledge/runbooks")
    parser.add_argument("--lexical-only", action="store_true", help="skip local embedding inference")
    parser.add_argument("--telemetry-lookback-hours", type=int, default=24)
    parser.add_argument("--query-text")
    parser.add_argument("--service", action="append", default=[])
    parser.add_argument("--environment")
    parser.add_argument("--incident-family")
    parser.add_argument("--document-type", action="append", choices=[kind.value for kind in KnowledgeType], default=[])
    parser.add_argument("--since", type=_time)
    parser.add_argument("--until", type=_time)
    parser.add_argument("--k", type=int, default=5)
    parser.add_argument("--mode", choices=[mode.value for mode in RetrievalMode], default="hybrid")
    parser.add_argument("--include-superseded", action="store_true")
    parser.add_argument("--output", default=None, help="optional JSON report path for evaluate")
    return parser


def main() -> None:
    args = _build_parser().parse_args()
    if args.k < 1 or args.k > 50:
        raise SystemExit("--k must be between 1 and 50")
    engine = make_engine(args.database_url)
    sessions = make_session_factory(engine)
    if engine.dialect.name == "sqlite":
        # Explicitly a local test/demo fallback; production-shaped retrieval is PG FTS + pgvector.
        Base.metadata.create_all(engine)
        with make_session_factory(engine)() as session:
            seed_service_catalog(session)
    elif engine.dialect.name != "postgresql":
        raise SystemExit("knowledge storage supports PostgreSQL or the SQLite test fallback")

    try:
        embedder = None if args.lexical_only else FastEmbedProvider()
        if args.command == "ingest-runbooks":
            documents, present, failures = read_runbooks(args.runbook_directory)
            report = index_documents(sessions, documents, source_name="runbooks", embedder=embedder,
                runbook_refs_present=present,
                source_failures=[(ref, exc, isinstance(exc, (OSError, TimeoutError))) for ref, exc in failures])
        elif args.command in ("ingest-all", "reindex"):
            with sessions() as session:
                documents, present, failures = collect_all_documents(session, args.runbook_directory,
                    telemetry_lookback_hours=args.telemetry_lookback_hours)
            report = index_documents(sessions, documents,
                source_name="reindex" if args.command == "reindex" else "all-sources",
                embedder=embedder, runbook_refs_present=present,
                source_failures=[(ref, exc, isinstance(exc, (OSError, TimeoutError))) for ref, exc in failures])
        elif args.command == "query":
            if not args.query_text:
                raise SystemExit("query requires --query-text")
            query = RetrievalQuery(query_text=args.query_text, service_ids=tuple(args.service),
                environment_id=args.environment, incident_family=args.incident_family,
                document_types=tuple(KnowledgeType(value) for value in args.document_type),
                time_start=args.since, time_end=args.until, result_count=args.k,
                include_superseded=args.include_superseded)
            with sessions() as session:
                report = KnowledgeRetriever(session, embedder).retrieve(query,
                    mode=RetrievalMode(args.mode)).model_dump(mode="json")
        elif args.command == "evaluate":
            report = evaluate_retrieval(sessions, embedder, k=args.k)
            if args.output:
                path = Path(args.output)
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
                report["report_path"] = str(path)
        else:
            with sessions() as session:
                report = {"documents": session.scalar(select(func.count()).select_from(KnowledgeDocumentRecord)),
                    "versions": session.scalar(select(func.count()).select_from(KnowledgeDocumentVersionRecord)),
                    "active_versions": session.scalar(select(func.count()).select_from(KnowledgeDocumentVersionRecord).where(KnowledgeDocumentVersionRecord.state == "active")),
                    "chunks": session.scalar(select(func.count()).select_from(KnowledgeChunkRecord)),
                    "backend": "postgresql+pgvector" if engine.dialect.name == "postgresql" else "sqlite_scan_fallback"}
        _print(report)
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
