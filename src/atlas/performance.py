"""Repeatable local-path performance probe; reports measurements, not SLOs."""

from __future__ import annotations

import argparse
import json
import math
import platform
import resource
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import UUID

from fastapi.testclient import TestClient
from sqlalchemy import select

from atlas.api.app import create_app
from atlas.detection import process_telemetry
from atlas.investigation.approval import decide_proposal
from atlas.investigation.remediation import request_execution, verify_recovery
from atlas.investigation.tools import InvestigationTools
from atlas.investigation.workflow import run_investigation, start_investigation
from atlas.knowledge.indexing import index_documents, read_runbooks
from atlas.knowledge.retrieval import KnowledgeRetriever
from atlas.knowledge.schemas import RetrievalQuery
from atlas.persistence.db import make_engine, make_session_factory
from atlas.persistence.models import (Base, IncidentRecord, IncidentServiceRecord,
    InvestigationProposalApprovalRecord)
from atlas.persistence.repository import envelope_from_record, persist_consumed_event, seed_service_catalog
from atlas.scenarios import get_scenario
from atlas.settings import Settings
from atlas.simulator import simulate_scenario


def _percentile(values: list[float], percentile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return round(ordered[max(0, math.ceil(percentile * len(ordered)) - 1)], 6)


def _memory_peak_bytes() -> int:
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(peak if platform.system() == "Darwin" else peak * 1024)


def _measure_api_process_startup() -> dict:
    """Measure from child-process launch to a successful liveness response."""
    try:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
    except OSError as exc:
        return {"status": "unavailable", "reason": type(exc).__name__}
    process = subprocess.Popen([sys.executable, "-m", "uvicorn", "atlas.api.app:app",
        "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    started = time.perf_counter()
    deadline = started + 15
    try:
        while time.perf_counter() < deadline:
            if process.poll() is not None:
                raise RuntimeError("API process exited before liveness became available")
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/health/live", timeout=.2) as response:
                    if response.status == 200:
                        return {"status": "measured", "seconds": round(time.perf_counter() - started, 6)}
            except (OSError, urllib.error.URLError):
                time.sleep(.025)
        raise TimeoutError("API process did not become live within 15 seconds")
    finally:
        process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=3)


def _trial(scenario_id: str) -> dict:
    end_to_end_started = time.perf_counter()
    engine = make_engine("sqlite:///:memory:")
    sessions = make_session_factory(engine)
    Base.metadata.create_all(engine)
    with sessions() as session:
        seed_service_catalog(session)
    settings = Settings(database_url="sqlite:///:memory:", investigation_provider="deterministic",
        investigation_max_parallel_agents=1)

    startup_started = time.perf_counter()
    app = create_app(settings, engine=engine, session_factory=sessions)
    app_factory_seconds = time.perf_counter() - startup_started
    api_process_startup_seconds = _measure_api_process_startup()
    scenario = get_scenario(scenario_id)
    events = simulate_scenario(scenario)
    api_batch_latencies = []
    with TestClient(app) as client:
        for offset in range(0, len(events), 100):
            batch = events[offset:offset + 100]
            started = time.perf_counter()
            response = client.post("/v1/events/batch", json={
                "events": [event.model_dump(mode="json") for event in batch]})
            elapsed = time.perf_counter() - started
            response.raise_for_status()
            api_batch_latencies.append(elapsed)
    api_seconds = sum(api_batch_latencies)

    process_latencies = []
    for offset, event in enumerate(events):
        started = time.perf_counter()
        with sessions() as session:
            persist_consumed_event(session, event, consumer_name="atlas-performance-probe",
                source_topic="offline.performance", source_partition=0,
                source_offset=offset, on_new_delivery=process_telemetry)
        process_latencies.append(time.perf_counter() - started)

    runbooks, refs, failures = read_runbooks("knowledge/runbooks")
    index_started = time.perf_counter()
    index_documents(sessions, runbooks, source_name="performance-runbooks", embedder=None,
        runbook_refs_present=refs)
    index_seconds = time.perf_counter() - index_started
    query = RetrievalQuery(query_text="inventory deployment rollback version regression",
        service_ids=(scenario.root_cause_service_id,), environment_id="atlas-local", result_count=5)
    retrieval_latencies = []
    hit_counts = []
    for _ in range(5):
        with sessions() as session:
            started = time.perf_counter()
            response = KnowledgeRetriever(session, embedder=None).retrieve(query)
            retrieval_latencies.append(time.perf_counter() - started)
            hit_counts.append(len(response.hits))

    with sessions() as session:
        incident = session.scalar(select(IncidentRecord).join(
            IncidentServiceRecord, IncidentServiceRecord.incident_id == IncidentRecord.incident_id
        ).where(IncidentServiceRecord.service_id == scenario.root_cause_service_id,
            IncidentRecord.environment_id == "atlas-local").order_by(
                IncidentRecord.first_observed_at).limit(1))
    if incident is None:
        raise RuntimeError("synthetic workload did not produce an incident")
    incident_id = incident.incident_id
    fault_start = min(event.occurred_at for event in events) + timedelta(
        seconds=scenario.fault_onset_seconds)
    detection_delay_seconds = (incident.first_observed_at - fault_start).total_seconds()
    investigation, _created = start_investigation(sessions, incident_id,
        idempotency_key=f"perf:{scenario_id}", settings=settings)
    investigation_started = time.perf_counter()
    result = run_investigation(sessions, investigation.investigation_id, settings=settings,
        tools=InvestigationTools(sessions))
    investigation_seconds = time.perf_counter() - investigation_started

    proposal = None
    from atlas.investigation.workflow import investigation_details
    result_detail = investigation_details(sessions, investigation.investigation_id)
    if result_detail["proposals"]:
        proposal = result_detail["proposals"][0]
    execution_seconds = verification_seconds = None
    verification_outcome = "no_actionable_proposal"
    if proposal is not None:
        proposal_id = UUID(proposal["proposal_id"])
        decision = decide_proposal(sessions, proposal_id, username="perf-approver",
            role="approver", decision="approved", comments="synthetic protocol benchmark")
        with sessions() as session:
            approval = session.scalar(select(InvestigationProposalApprovalRecord).where(
                InvestigationProposalApprovalRecord.proposal_id == proposal_id))
        started = time.perf_counter()
        execution = request_execution(sessions, incident_id=incident_id,
            investigation_id=investigation.investigation_id, proposal_id=proposal_id,
            approval_id=approval.approval_id,
            idempotency_key=f"perf:{scenario_id}:{investigation.investigation_id}",
            authenticated_actor="perf-executor")
        execution_seconds = round(time.perf_counter() - started, 6)
        started = time.perf_counter()
        verification = verify_recovery(sessions, UUID(execution["execution_id"]),
            actor="perf-verifier")
        verification_seconds = round(time.perf_counter() - started, 6)
        verification_outcome = verification["outcome"]
    engine.dispose()
    return {
        "scenario_id": scenario_id,
        "event_count": len(events),
        "api_batches": len(api_batch_latencies),
        "api_ingestion_seconds": round(api_seconds, 6),
        "api_events_per_second": round(len(events) / api_seconds, 3) if api_seconds else None,
        "api_batch_latency_seconds": {"median": _percentile(api_batch_latencies, .5),
            "p95": _percentile(api_batch_latencies, .95)},
        "consumer_processing_per_event_seconds": {"median": _percentile(process_latencies, .5),
            "p95": _percentile(process_latencies, .95),
            "total": round(sum(process_latencies), 6)},
        "runbook_indexing_seconds": round(index_seconds, 6),
        "runbook_read_failures": len(failures),
        "retrieval_seconds": {"median": _percentile(retrieval_latencies, .5),
            "p95": _percentile(retrieval_latencies, .95), "hit_counts": hit_counts},
        "investigation_seconds": round(investigation_seconds, 6),
        "investigation_state": result.state.value,
        "simulated_execution_seconds": execution_seconds,
        "verification_seconds": verification_seconds,
        "verification_outcome": verification_outcome,
        "detection_delay_seconds": round(detection_delay_seconds, 3),
        "end_to_end_local_seconds": round(time.perf_counter() - end_to_end_started, 6),
        "app_factory_setup_seconds": round(app_factory_seconds, 6),
        "api_process_startup": api_process_startup_seconds,
        "python_process_peak_rss_bytes": _memory_peak_bytes(),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Measure repeatable deterministic ATLAS local paths.")
    parser.add_argument("--scenario", default="deployment-regression-inventory")
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if not 1 <= args.repetitions <= 10:
        parser.error("--repetitions must be between 1 and 10")
    reports = [_trial(args.scenario) for _ in range(args.repetitions)]
    payload = {
        "benchmark": "atlas-local-performance.v1",
        "measured_at": datetime.now(timezone.utc).isoformat(),
        "environment": {"platform": platform.platform(), "python": platform.python_version(),
            "database": "in-memory SQLite test fallback", "transport": "FastAPI TestClient; no Kafka",
            "provider": "deterministic", "model": None,
            "reported_host_hardware": "Apple M4, 8-core GPU, 16 GB unified memory"},
        "repetitions": args.repetitions,
        "limitations": ["SQLite/TestClient does not measure PostgreSQL, Kafka, network or production throughput.",
            "RSS is whole-process peak and includes Python/model libraries; it is not per-service memory.",
            "No Ollama server/model was used. Human approval latency is excluded.",
            "Synthetic simulator inputs are repeatable workload, not production representativeness."],
        "runs": reports,
    }
    rendered = json.dumps(payload, indent=2, sort_keys=True)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)


if __name__ == "__main__":
    main()
