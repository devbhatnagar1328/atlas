"""Bounded investigator worker and deterministic scenario CLI."""
from __future__ import annotations

import argparse
import base64
import getpass
import json
import os
import time
from dataclasses import replace
from pathlib import Path
from uuid import UUID

from sqlalchemy import select

from atlas.detection import process_telemetry
from atlas.investigation.tools import InvestigationTools
from atlas.investigation.workflow import (cancel_investigation,
    investigation_details, process_ready_investigations, retry_investigation,
    run_investigation, start_investigation)
from atlas.investigation.approval import authenticate_local_approver
from atlas.investigation.remediation import (close_incident, execution_details,
    process_pending_executions, request_execution, run_execution,
    verification_details, verify_recovery)
from atlas.knowledge.embedding import FastEmbedProvider
from atlas.persistence.db import make_engine, make_session_factory
from atlas.persistence.models import (AlertEventRecord, AlertRecord, Base, EventRecord,
    IncidentAlertRecord, IncidentRecord, RecoveryVerificationRecord,
    RemediationExecutionRecord)
from atlas.persistence.repository import persist_consumed_event, seed_service_catalog, ping_database
from atlas.scenarios import get_scenario
from atlas.settings import Settings
from atlas.simulator import SimulationConfig, simulate_scenario
from atlas.metrics import investigation_metrics
from atlas.metrics_server import MetricsEndpoint


def _parser():
    parser = argparse.ArgumentParser(prog="atlas-investigator")
    parser.add_argument("command", choices=("start", "run", "scenario-run",
        "work", "status", "tasks", "evidence", "hypotheses", "proposals",
        "verification-plans", "retry", "cancel", "evaluate", "provider-health",
        "validate-config", "hash-approver-password", "execute", "execution-status",
        "reconcile-execution", "work-executions", "verify", "verification-status", "recovery-status",
        "close-incident", "evaluate-unified"))
    parser.add_argument("--incident-id", type=UUID)
    parser.add_argument("--investigation-id", type=UUID)
    parser.add_argument("--scenario-id")
    parser.add_argument("--idempotency-key")
    parser.add_argument("--task-id", type=UUID)
    parser.add_argument("--execution-id", type=UUID)
    parser.add_argument("--proposal-id", type=UUID)
    parser.add_argument("--approval-id", type=UUID)
    parser.add_argument("--database-url", default=os.getenv("ATLAS_DATABASE_URL",
        Settings().database_url))
    parser.add_argument("--local-embeddings", action="store_true")
    parser.add_argument("--loop", action="store_true")
    parser.add_argument("--poll-seconds", type=float, default=1.)
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--output", type=Path,
        help="write evaluation JSON to this path (evaluate command only)")
    parser.add_argument("--username")
    parser.add_argument("--reason")
    parser.add_argument("--provider", choices=("deterministic", "ollama", "both"))
    return parser


def _emit(value):
    print(json.dumps(value, indent=2, sort_keys=True, default=str))


def _cli_approver(settings, username):
    if not username or ":" in username:
        raise SystemExit("this command requires --username for a configured approver")
    password = getpass.getpass("Approver password: ")
    token = base64.b64encode(f"{username}:{password}".encode()).decode()
    identity = authenticate_local_approver(settings, f"Basic {token}")
    if not identity or identity[1] not in {"approver", "admin"}:
        raise SystemExit("configured approver authentication failed")
    return identity


def main():
    args = _parser().parse_args()
    settings = Settings.from_env()
    if args.command == "hash-approver-password":
        if not args.username or len(args.username) > 128 or ":" in args.username:
            raise SystemExit("hash-approver-password requires --username (no colon, max 128 chars)")
        from atlas.investigation.approval import password_verifier
        salt, digest = password_verifier(getpass.getpass("New approver password: "))
        _emit({args.username: {"role": "approver", "salt": salt, "password_hash": digest}})
        return
    if args.provider in {"deterministic", "ollama"} and args.command != "evaluate":
        settings = replace(settings, investigation_provider=args.provider)
    if args.database_url != settings.database_url:
        settings = replace(settings, database_url=args.database_url)
    if args.poll_seconds < .1 or args.poll_seconds > 60:
        raise SystemExit("--poll-seconds must be between 0.1 and 60")
    if not 1 <= args.limit <= 25:
        raise SystemExit("--limit must be between 1 and 25")
    if args.command == "validate-config":
        _emit({"valid": True, "provider": settings.investigation_provider,
            "model": settings.ollama_model if settings.investigation_provider == "ollama" else None,
            "max_concurrent_generations": 1,
            "approver_count": len(__import__("json").loads(settings.local_approvers_json or "{}"))})
        return
    if args.command == "provider-health":
        from atlas.investigation.provider import configured_provider
        provider = configured_provider(settings)
        try:
            result = provider.health() if hasattr(provider, "health") else {
                "status": "ready", "provider": "deterministic"}
            _emit(result)
        finally:
            if hasattr(provider, "close"):
                provider.close()
        return
    engine = make_engine(args.database_url)
    sessions = make_session_factory(engine)
    if engine.dialect.name == "sqlite":
        Base.metadata.create_all(engine)
        with sessions() as session:
            seed_service_catalog(session)
        # In-memory SQLite is for deterministic tests and serial local execution.
        settings = replace(settings, investigation_max_parallel_agents=1)
    elif engine.dialect.name != "postgresql":
        raise SystemExit("investigation storage supports PostgreSQL or the SQLite test fallback")
    embedder = FastEmbedProvider() if args.local_embeddings else None
    tools = InvestigationTools(sessions, embedder=embedder)
    metrics_endpoint = None
    try:
        if args.command == "start":
            if not args.incident_id:
                raise SystemExit("start requires --incident-id")
            result, created = start_investigation(sessions, args.incident_id,
                idempotency_key=args.idempotency_key or f"incident:{args.incident_id}",
                settings=settings)
            _emit({"created": created, "investigation": result.model_dump(mode="json")})
        elif args.command in {"run", "scenario-run"}:
            if args.command == "scenario-run":
                if not args.scenario_id:
                    raise SystemExit("scenario-run requires --scenario-id")
                incident_id = _seed_scenario(sessions, args.scenario_id)
                key = args.idempotency_key or f"scenario:{args.scenario_id}"
            else:
                if not args.incident_id:
                    raise SystemExit("run requires --incident-id")
                incident_id = args.incident_id
                key = args.idempotency_key or f"incident:{incident_id}"
            investigation, created = start_investigation(sessions, incident_id,
                idempotency_key=key, settings=settings)
            result = run_investigation(sessions, investigation.investigation_id,
                settings=settings, tools=tools)
            details = investigation_details(sessions, investigation.investigation_id)
            _emit({"created": created, "result": details})
        elif args.command == "work":
            if args.loop:
                with sessions() as session:
                    ping_database(session)
                metrics_endpoint = MetricsEndpoint(settings.investigator_metrics_port,
                    investigation_metrics)
                while True:
                    results = process_ready_investigations(sessions, limit=args.limit,
                        settings=settings, tools=tools)
                    if results:
                        _emit({"processed": [item.model_dump(mode="json") for item in results]})
                    time.sleep(args.poll_seconds)
            else:
                results = process_ready_investigations(sessions, limit=args.limit,
                    settings=settings, tools=tools)
                _emit({"processed": [item.model_dump(mode="json") for item in results]})
        elif args.command in {"status", "tasks", "evidence", "hypotheses",
                              "proposals", "verification-plans"}:
            if not args.investigation_id:
                raise SystemExit(f"{args.command} requires --investigation-id")
            if args.command == "status":
                detail = investigation_details(sessions, args.investigation_id)
                _emit({"investigation": detail["investigation"], "audit": detail["audit"]})
            else:
                detail = investigation_details(sessions, args.investigation_id)
                key = {"tasks": "tasks", "evidence": "evidence",
                    "hypotheses": "hypotheses", "proposals": "proposals",
                    "verification-plans": "verification_plans"}[args.command]
                _emit({"investigation_id": str(args.investigation_id), key: detail[key]})
        elif args.command == "retry":
            if not args.investigation_id:
                raise SystemExit("retry requires --investigation-id")
            count = retry_investigation(sessions, args.investigation_id, task_id=args.task_id)
            _emit({"scheduled_tasks": count})
        elif args.command == "cancel":
            if not args.investigation_id:
                raise SystemExit("cancel requires --investigation-id")
            _emit(cancel_investigation(sessions, args.investigation_id).model_dump(mode="json"))
        elif args.command == "execute":
            if not all((args.incident_id, args.investigation_id, args.proposal_id,
                    args.approval_id, args.idempotency_key)):
                raise SystemExit("execute requires incident, investigation, proposal, approval and idempotency IDs")
            identity = _cli_approver(settings, args.username)
            _emit(request_execution(sessions, incident_id=args.incident_id,
                investigation_id=args.investigation_id, proposal_id=args.proposal_id,
                approval_id=args.approval_id, idempotency_key=args.idempotency_key,
                authenticated_actor=identity[0]))
        elif args.command in {"execution-status", "reconcile-execution"}:
            if not args.execution_id:
                raise SystemExit(f"{args.command} requires --execution-id")
            if args.command == "reconcile-execution":
                identity = _cli_approver(settings, args.username)
                _emit(run_execution(sessions, args.execution_id, actor=identity[0]))
            else:
                _emit(execution_details(sessions, args.execution_id))
        elif args.command == "work-executions":
            if args.loop:
                with sessions() as session:
                    ping_database(session)
                metrics_endpoint = MetricsEndpoint(settings.investigator_metrics_port,
                    investigation_metrics)
                while True:
                    results = process_pending_executions(sessions, limit=args.limit)
                    if results:
                        _emit({"processed": results})
                    time.sleep(args.poll_seconds)
            else:
                _emit({"processed": process_pending_executions(sessions, limit=args.limit)})
        elif args.command == "verify":
            if not args.execution_id:
                raise SystemExit("verify requires --execution-id")
            identity = _cli_approver(settings, args.username)
            _emit(verify_recovery(sessions, args.execution_id, actor=identity[0]))
        elif args.command == "verification-status":
            if not args.execution_id:
                raise SystemExit("verification-status requires --execution-id")
            with sessions() as session:
                from atlas.persistence.models import RecoveryVerificationRecord
                row = session.scalar(select(RecoveryVerificationRecord).where(
                    RecoveryVerificationRecord.execution_id == args.execution_id).order_by(
                        RecoveryVerificationRecord.created_at.desc()))
            if not row:
                raise SystemExit("no verification result exists")
            _emit(verification_details(sessions, row.verification_id))
        elif args.command == "recovery-status":
            if not args.incident_id:
                raise SystemExit("recovery-status requires --incident-id")
            with sessions() as session:
                incident = session.get(IncidentRecord, args.incident_id)
                if not incident:
                    raise SystemExit("incident not found")
                executions = session.scalars(select(RemediationExecutionRecord).where(
                    RemediationExecutionRecord.incident_id == args.incident_id).order_by(
                        RemediationExecutionRecord.created_at.desc()).limit(10)).all()
                verification = session.scalar(select(RecoveryVerificationRecord).join(
                    RemediationExecutionRecord).where(
                        RemediationExecutionRecord.incident_id == args.incident_id).order_by(
                            RecoveryVerificationRecord.created_at.desc()))
                result = {"incident_id": str(args.incident_id), "incident_state": incident.status,
                    "latest_verification": verification_details(sessions, verification.verification_id) if verification else None,
                    "executions": [execution_details(sessions, row.execution_id) for row in executions]}
            _emit(result)
        elif args.command == "close-incident":
            if not args.incident_id:
                raise SystemExit("close-incident requires --incident-id")
            if not args.reason:
                raise SystemExit("close-incident requires --reason")
            identity = _cli_approver(settings, args.username)
            _emit({"incident_id": str(args.incident_id), "status": "CLOSED",
                "transitioned": str(close_incident(sessions, args.incident_id,
                    actor=identity[0], reason=args.reason))})
        elif args.command == "evaluate-unified":
            from atlas.evaluation import evaluate as evaluate_detection
            from atlas.investigation.evaluation import (ScenarioEvaluationCase,
                evaluate_scenarios, evaluate_simulated_remediation)
            from atlas.investigation.provider import OllamaProvider
            from atlas.knowledge.indexing import index_documents, read_runbooks
            from atlas.scenarios import SCENARIOS
            detection_report = evaluate_detection()
            benchmark_engine = make_engine("sqlite:///:memory:")
            Base.metadata.create_all(benchmark_engine)
            benchmark_sessions = make_session_factory(benchmark_engine)
            with benchmark_sessions() as session:
                seed_service_catalog(session)
            runbooks, runbook_refs, _failures = read_runbooks("knowledge/runbooks")
            if runbooks:
                index_documents(benchmark_sessions, runbooks, source_name="benchmark-runbooks",
                    embedder=None, runbook_refs_present=runbook_refs)
            cases = []
            for scenario_id, scenario in SCENARIOS.items():
                case_incident_id = _seed_scenario(benchmark_sessions, scenario_id)
                cases.append(ScenarioEvaluationCase(scenario_id=scenario_id,
                    incident_id=case_incident_id,
                    expected_service_id=scenario.root_cause_service_id,
                    expected_family=scenario.incident_type.value,
                    expected_signals=tuple(item.signal for item in scenario.expected_evidence)))
            deterministic_settings = replace(settings, investigation_provider="deterministic")
            benchmark_settings = replace(deterministic_settings,
                investigation_max_parallel_agents=1)
            deterministic = evaluate_scenarios(benchmark_sessions, tuple(cases), settings=benchmark_settings)
            ollama = OllamaProvider(settings)
            try:
                health = ollama.health()
            finally:
                ollama.close()
            llm_report = None
            if health.get("status") == "ready":
                llm_report = evaluate_scenarios(benchmark_sessions, tuple(cases),
                    settings=replace(settings, investigation_provider="ollama",
                        investigation_max_parallel_agents=1))
            remediation = evaluate_simulated_remediation(benchmark_sessions,
                tuple(cases), settings=benchmark_settings)
            benchmark_engine.dispose()
            _emit({"evaluation_version": "atlas-unified-m8.v1", "synthetic_only": True,
                "scenario_manifest_sha256": deterministic["scenario_manifest_sha256"],
                "configurations": {
                    "rule_based_detection": {"metrics": detection_report["aggregate"],
                        "per_scenario": detection_report["per_scenario"]},
                    "alert_rule_root_cause_baseline": {"top1_accuracy": deterministic["metrics"]["baseline_top1_accuracy"],
                        "per_scenario": [{"scenario_id": row["scenario_id"], "baseline": row["baseline"],
                            "correct": row["baseline_top1_correct"]} for row in deterministic["cases"]]},
                    "deterministic_multi_agent": deterministic,
                    "ml_assisted": {"status": "not_evaluated_no_trained_predictions_in_scenario_manifest"},
                    "single_agent_ablation": {"status": "not_implemented_as_isolated_versioned_configuration"},
                    "ollama_multi_agent": llm_report,
                    "ollama_availability": health,
                    "remediation_and_verification": remediation},
                "limitations": ["All quality metrics use synthetic simulator labels and do not estimate real-world performance.",
                    "No fair ML-assisted or isolated single-agent comparison is available in the current version.",
                    "Remediation uses a clearly marked synthetic benchmark approver and measures protocol behavior, not human approval quality.",
                    "False recovery rate cannot be estimated because the deterministic simulator has no independent persistent-fault oracle."]})
        elif args.command == "evaluate":
            from atlas.investigation.evaluation import (ScenarioEvaluationCase,
                evaluate_scenarios)
            from atlas.scenarios import SCENARIOS

            cases = []
            for scenario_id, scenario in SCENARIOS.items():
                incident_id = _seed_scenario(sessions, scenario_id)
                cases.append(ScenarioEvaluationCase(
                    scenario_id=scenario_id,
                    incident_id=incident_id,
                    expected_service_id=scenario.root_cause_service_id,
                    expected_family=scenario.incident_type.value,
                    expected_signals=tuple(item.signal for item in scenario.expected_evidence),
                ))
            selected = args.provider or settings.investigation_provider
            if selected == "both":
                deterministic_settings = replace(settings, investigation_provider="deterministic")
                deterministic = evaluate_scenarios(sessions, tuple(cases),
                    settings=deterministic_settings)
                from atlas.investigation.provider import OllamaProvider
                health_provider = OllamaProvider(settings)
                health = health_provider.health()
                health_provider.close()
                report = {"deterministic": deterministic, "ollama_availability": health,
                    "ollama": None}
                if health["status"] == "ready":
                    ollama_settings = replace(settings, investigation_provider="ollama")
                    report["ollama"] = evaluate_scenarios(sessions, tuple(cases),
                        settings=ollama_settings)
                else:
                    report["ollama_status"] = "not_evaluated_provider_or_model_unavailable"
            else:
                report_settings = replace(settings, investigation_provider=selected)
                report = evaluate_scenarios(sessions, tuple(cases), settings=report_settings)
            rendered = json.dumps(report, indent=2, sort_keys=True, default=str)
            if args.output:
                args.output.write_text(rendered + "\n", encoding="utf-8")
                selected_report = report.get("deterministic", report)
                _emit({"report_path": str(args.output),
                    "metrics": selected_report.get("metrics"),
                    "ollama_metrics": report.get("ollama", {}).get("metrics") if report.get("ollama") else None,
                    "scenario_manifest_sha256": selected_report.get("scenario_manifest_sha256")})
            else:
                print(rendered)
    finally:
        if metrics_endpoint is not None:
            metrics_endpoint.close()
        engine.dispose()


def _seed_scenario(session_factory, scenario_id: str) -> UUID:
    """Create source events through the same detector path; labels stay out of agent tools."""
    scenario = get_scenario(scenario_id)
    # Separate environments prevent open incidents from distinct cases from being
    # coalesced by the detector's normal same-service incident correlation.
    events = simulate_scenario(scenario, SimulationConfig(
        environment_id=f"eval-{scenario_id}"))
    consumer = "atlas-deterministic-scenario-runner"
    source_topic = f"atlas.scenario.events.{scenario_id}"
    for offset, event in enumerate(events):
        with session_factory() as session:
            already_seeded = session.get(EventRecord, event.event_id) is not None
        if already_seeded:
            continue
        with session_factory() as session:
            persist_consumed_event(session, event, consumer_name=consumer,
                source_topic=source_topic, source_partition=0, source_offset=offset,
                on_new_delivery=process_telemetry)
    correlation = events[0].correlation_id
    with session_factory() as session:
        # Evaluator/scenario runner may inspect labels to find the generated incident;
        # this selection occurs outside the runtime investigator inputs.
        incident = session.scalar(select(IncidentRecord).join(IncidentAlertRecord,
            IncidentAlertRecord.incident_id == IncidentRecord.incident_id
        ).join(AlertRecord, IncidentAlertRecord.alert_id == AlertRecord.alert_id
        ).join(AlertEventRecord, AlertEventRecord.alert_id == AlertRecord.alert_id
        ).join(EventRecord, AlertEventRecord.event_id == EventRecord.event_id
        ).where(EventRecord.correlation_id == correlation)
            .order_by(IncidentRecord.first_observed_at).limit(1))
        if incident is None:
            raise RuntimeError("scenario event stream did not produce an eligible incident")
        return incident.incident_id


if __name__ == "__main__":
    main()
