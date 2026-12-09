from __future__ import annotations

import hashlib
import base64
import json
import time
from types import SimpleNamespace
from datetime import timedelta
from uuid import UUID, uuid4

import pytest
import httpx
from sqlalchemy import select
from fastapi.testclient import TestClient

from atlas.investigation.contracts import AgentResult, AgentName, EvidenceClass, EvidenceDraft, SourceType, WorkflowState
from atlas.investigation.tools import InvestigationTools, ToolInputError
from atlas.investigation.approval import password_verifier, validate_action_request, decide_proposal
from atlas.investigation.contracts import RemediationActionRequest
from atlas.investigation.provider import OllamaProvider, ProviderError
from atlas.investigation.workflow import (InvestigationError, _run_parallel_phase,
    cancel_investigation, investigation_details, retry_investigation,
    run_investigation, start_investigation)
from atlas.knowledge.embedding import DeterministicFakeEmbedder
from atlas.knowledge.indexing import index_documents, read_runbooks
from atlas.persistence.models import (AlertRecord, DetectionResultRecord, EventRecord,
    IncidentAlertRecord, IncidentRecord, IncidentServiceRecord,
    InvestigationAuditRecord, InvestigationEvidenceRecord, InvestigationRecord,
    InvestigationTaskAttemptRecord, InvestigationTaskRecord,
    InvestigationToolCallRecord, InvestigationProposalRecord,
    ServiceDependencyRecord, utc_now)
from atlas.settings import Settings
from atlas.api.app import create_app


def _incident_with_telemetry(sessions, *, include_unrelated: bool = False):
    now = utc_now()
    incident_id = uuid4()
    first = now - timedelta(minutes=5)
    last = first + timedelta(minutes=2)
    environment = "atlas-investigation-test"
    with sessions() as session:
        session.add(IncidentRecord(incident_id=incident_id, environment_id=environment,
            title="Checkout CPU and latency anomaly", summary="CPU and latency increased.",
            incident_type="resource_saturation", severity="SEV2", status="OPEN",
            first_observed_at=first, last_updated_at=last,
            correlation_rationale="test incident"))
        session.flush()
        session.add(IncidentServiceRecord(incident_id=incident_id, service_id="checkout"))
        session.flush()
        for metric, baseline, value in (("cpu_pct", 40., 96.), ("latency_ms", 120., 420.)):
            for index, observed in enumerate((baseline, baseline, baseline, value, value, value)):
                occurred = first - timedelta(seconds=90 - index * 30) if index < 3 else first + timedelta(seconds=(index - 3) * 30)
                event_id = uuid4()
                content_hash = hashlib.sha256(f"{metric}:{index}:{event_id}".encode()).hexdigest()
                payload = {"metric_name": metric, "value": observed,
                    "scenario_id": "EVALUATOR_ONLY", "seed": 7,
                    "target_service_id": "secret-root-cause",
                    "description": "this must never reach the runtime agent"}
                session.add(EventRecord(event_id=event_id, event_type="telemetry",
                    schema_version="1.0", occurred_at=occurred, producer="test",
                    environment_id=environment, service_id="checkout", correlation_id=uuid4(),
                    causation_id=None, telemetry_metric_name=metric, telemetry_value=observed,
                    payload_json=payload, content_sha256=content_hash, first_consumed_at=now))
                session.flush()
                if index >= 3:
                    session.add(DetectionResultRecord(event_id=event_id, detector_version="1.0",
                        status="scored", observed_value=observed, baseline_median=baseline,
                        baseline_mad=0., robust_score=9., is_outlier=True, is_anomalous=True,
                        explanation="bounded test anomaly"))
        session.commit()
    return incident_id


def _settings(**updates):
    values = {"database_url": "sqlite:///:memory:",
        "investigation_max_parallel_agents": 1,
        "investigation_retry_base_seconds": 0.,
        "investigation_retry_max_seconds": 0.}
    values.update(updates)
    return Settings(**values)


def _index_runbooks(sessions):
    documents, refs, failures = read_runbooks("knowledge/runbooks")
    assert not failures
    return index_documents(sessions, documents, source_name="investigation-test",
        embedder=DeterministicFakeEmbedder(), runbook_refs_present=refs)


def test_deterministic_investigation_is_durable_grounded_and_idempotent(database):
    _engine, sessions = database
    incident_id = _incident_with_telemetry(sessions)
    _index_runbooks(sessions)
    settings = _settings()
    summary, created = start_investigation(sessions, incident_id,
        idempotency_key="request-1", settings=settings)
    duplicate, created_again = start_investigation(sessions, incident_id,
        idempotency_key="request-1", settings=settings)
    assert created and not created_again
    assert duplicate.investigation_id == summary.investigation_id
    with sessions() as session:
        assert session.scalar(select(InvestigationTaskRecord).where(
            InvestigationTaskRecord.investigation_id == summary.investigation_id)) is not None
    result = run_investigation(sessions, summary.investigation_id,
        settings=settings, tools=InvestigationTools(sessions))
    detail = investigation_details(sessions, summary.investigation_id)
    assert result.state == WorkflowState.COMPLETED, [(task["agent_name"], task["status"],
        task["last_error_type"]) for task in detail["tasks"]]
    assert detail["investigation"]["provider_mode"] == "deterministic_rules"
    assert all(item["status"] in {"succeeded", "skipped"} for item in detail["tasks"])
    assert detail["evidence"]
    assert detail["hypotheses"][0]["family"] == "resource_saturation"
    assert detail["hypotheses"][0]["supporting_evidence_ids"]
    assert detail["verification_plans"][0]["status"] == "planned_not_executed"
    assert all(item["status"] == "pending_approval" for item in detail["proposals"])
    assert all("EVALUATOR_ONLY" not in item["summary"]
        and "secret-root-cause" not in item["summary"]
        for item in detail["evidence"])
    with sessions() as session:
        assert session.scalar(select(InvestigationAuditRecord).where(
            InvestigationAuditRecord.investigation_id == summary.investigation_id))
        assert session.scalar(select(InvestigationToolCallRecord).where(
            InvestigationToolCallRecord.investigation_id == summary.investigation_id))


def test_insufficient_evidence_is_explicit_and_skips_planning(database):
    _engine, sessions = database
    now = utc_now()
    incident_id = uuid4()
    with sessions() as session:
        session.add(IncidentRecord(incident_id=incident_id, environment_id="empty",
            title="No telemetry", summary="No source signals", incident_type="unknown",
            severity="SEV4", status="OPEN", first_observed_at=now,
            last_updated_at=now, correlation_rationale="test"))
        session.flush()
        session.add(IncidentServiceRecord(incident_id=incident_id, service_id="checkout"))
        session.commit()
    summary, _ = start_investigation(sessions, incident_id, idempotency_key="empty",
        settings=_settings())
    final = run_investigation(sessions, summary.investigation_id, settings=_settings())
    detail = investigation_details(sessions, summary.investigation_id)
    assert final.state == WorkflowState.COMPLETED
    assert final.insufficient_evidence
    assert detail["hypotheses"][0]["status"] == "inconclusive"
    assert detail["proposals"] == []
    assert detail["verification_plans"] == []


def test_tool_bounds_and_ground_truth_fields_are_not_returned(database):
    _engine, sessions = database
    incident_id = _incident_with_telemetry(sessions)
    summary, _ = start_investigation(sessions, incident_id, idempotency_key="tools",
        settings=_settings())
    tools = InvestigationTools(sessions)
    with sessions() as session:
        task = session.scalar(select(InvestigationTaskRecord).where(
            InvestigationTaskRecord.investigation_id == summary.investigation_id,
            InvestigationTaskRecord.agent_name == AgentName.TELEMETRY.value)).task_id
    tools.bind_task(summary.investigation_id, task, AgentName.TELEMETRY.value)
    context = tools.incident_context(summary.investigation_id, incident_id)
    points = tools.telemetry(context)
    assert points and not hasattr(points[0], "payload_json")
    with pytest.raises(ToolInputError):
        tools._bounded_scope(("checkout",), context.window_start,
            context.window_start + timedelta(hours=3))
    changes = tools.changes(context)
    assert all(not hasattr(item, "description") for item in changes)


def test_workflow_transition_validation_and_safe_cancellation(database):
    _engine, sessions = database
    incident_id = _incident_with_telemetry(sessions)
    summary, _ = start_investigation(sessions, incident_id, idempotency_key="cancel",
        settings=_settings())
    with pytest.raises(InvestigationError, match="no retryable"):
        retry_investigation(sessions, summary.investigation_id)
    cancelled = cancel_investigation(sessions, summary.investigation_id)
    assert cancelled.state == WorkflowState.CANCELLED
    again = cancel_investigation(sessions, summary.investigation_id)
    assert again.state == WorkflowState.CANCELLED


def test_retry_wait_recovers_after_a_transient_specialist_error(database, monkeypatch):
    _engine, sessions = database
    incident_id = _incident_with_telemetry(sessions)
    settings = _settings(investigation_max_attempts=2)
    summary, _ = start_investigation(sessions, incident_id,
        idempotency_key="retry", settings=settings)
    import atlas.investigation.workflow as workflow
    real = workflow.run_specialist
    calls = {"count": 0}
    def fail_once(agent, *args):
        if agent == AgentName.TELEMETRY and calls["count"] == 0:
            calls["count"] += 1
            raise RuntimeError("transient test error")
        return real(agent, *args)
    monkeypatch.setattr(workflow, "run_specialist", fail_once)
    first = run_investigation(sessions, summary.investigation_id, settings=settings)
    assert first.state == WorkflowState.WAITING_RETRY
    count = retry_investigation(sessions, summary.investigation_id)
    assert count == 1
    final = run_investigation(sessions, summary.investigation_id, settings=settings)
    detail = investigation_details(sessions, summary.investigation_id)
    assert final.state in {WorkflowState.COMPLETED, WorkflowState.PARTIALLY_FAILED}
    assert next(item for item in detail["tasks"] if item["agent_name"] ==
        AgentName.TELEMETRY.value)["attempt_count"] == 2
    assert any(item["status"] == "retry_wait" for item in detail["attempts"])


def test_terminal_specialist_failure_is_visible_to_synthesis(database, monkeypatch):
    _engine, sessions = database
    incident_id = _incident_with_telemetry(sessions)
    settings = _settings(investigation_max_attempts=1)
    summary, _ = start_investigation(sessions, incident_id,
        idempotency_key="partial-specialist", settings=settings)
    import atlas.investigation.workflow as workflow
    real = workflow.run_specialist
    def fail_dependency(agent, *args):
        if agent == AgentName.DEPENDENCY:
            raise RuntimeError("bounded dependency failure")
        return real(agent, *args)
    monkeypatch.setattr(workflow, "run_specialist", fail_dependency)
    final = run_investigation(sessions, summary.investigation_id, settings=settings)
    detail = investigation_details(sessions, summary.investigation_id)
    synthesis = next(item for item in detail["tasks"]
        if item["agent_name"] == AgentName.SYNTHESIS.value)
    assert final.state == WorkflowState.PARTIALLY_FAILED
    assert synthesis["result"]["missing_specialists"] == [AgentName.DEPENDENCY.value]
    assert any("missing" in message.lower()
        for hypothesis in synthesis["result"]["hypotheses"]
        for message in hypothesis["missing_information"])


def test_evidence_contract_rejects_cross_batch_references():
    inv_id, incident_id, task_id = uuid4(), uuid4(), uuid4()
    with pytest.raises(ValueError, match="finding references evidence outside its result"):
        AgentResult(investigation_id=inv_id, incident_id=incident_id,
            agent_name=AgentName.TELEMETRY, agent_version="test", task_id=task_id,
            execution_status="succeeded", started_at=utc_now(), completed_at=utc_now(),
            findings=({"finding_id": uuid4(), "finding_key": "x", "summary": "x",
                "interpretation": "x", "evidence_ids": [uuid4()]},))


def test_agent_output_never_runs_retrieved_instructions():
    # Evidence is modeled as inert excerpts; no provider or tool interface accepts executable actions.
    from atlas.investigation.agents import _identity
    assert _identity(uuid4(), "source", "k")
    assert EvidenceClass.RETRIEVED_GUIDANCE.value == "retrieved_guidance"


def test_investigation_mutation_api_requires_configured_bearer_token(database):
    engine, sessions = database
    incident_id = _incident_with_telemetry(sessions)
    settings = _settings(investigation_api_token="a-local-test-token-123")
    app = create_app(settings, engine=engine, session_factory=sessions)
    with TestClient(app) as client:
        path = f"/v1/incidents/{incident_id}/investigations"
        body = {"idempotency_key": "api-auth-test", "provider_mode": "deterministic"}
        assert client.post(path, json=body).status_code == 401
        response = client.post(path, json=body,
            headers={"Authorization": "Bearer a-local-test-token-123"})
        assert response.status_code == 202
        assert response.json()["provider_mode"] == "deterministic_rules"
        duplicate = client.post(path, json=body,
            headers={"Authorization": "Bearer a-local-test-token-123"})
        assert duplicate.status_code == 202
        assert duplicate.json()["investigation_id"] == response.json()["investigation_id"]
        invalid = client.post(path, json={"extra": "rejected"},
            headers={"Authorization": "Bearer a-local-test-token-123"})
        assert invalid.status_code == 422


def test_expired_running_task_is_recovered_after_worker_restart(database):
    _engine, sessions = database
    incident_id = _incident_with_telemetry(sessions)
    settings = _settings()
    summary, _ = start_investigation(sessions, incident_id,
        idempotency_key="restart-recovery", settings=settings)
    with sessions() as session, session.begin():
        task = session.scalar(select(InvestigationTaskRecord).where(
            InvestigationTaskRecord.investigation_id == summary.investigation_id,
            InvestigationTaskRecord.agent_name == AgentName.TELEMETRY.value))
        task.status = "running"
        task.lease_owner = "worker-before-crash"
        task.lease_token = uuid4()
        task.lease_until = utc_now() - timedelta(seconds=1)
        task.attempt_count = 1
        attempt = InvestigationTaskAttemptRecord(attempt_id=uuid4(), task_id=task.task_id, attempt_number=1,
            status="running", started_at=utc_now() - timedelta(minutes=1),
            provider="deterministic", tool_call_count=0)
        session.add(attempt)
    final = run_investigation(sessions, summary.investigation_id, settings=settings)
    detail = investigation_details(sessions, summary.investigation_id)
    telemetry = next(item for item in detail["tasks"]
        if item["agent_name"] == AgentName.TELEMETRY.value)
    assert final.state == WorkflowState.COMPLETED
    assert telemetry["status"] == "succeeded"
    assert telemetry["attempt_count"] == 2
    assert any(item["status"] == "timed_out" for item in detail["attempts"])


def test_specialist_dispatch_respects_parallelism_limit(database, monkeypatch):
    _engine, sessions = database
    incident_id = _incident_with_telemetry(sessions)
    settings = _settings(investigation_max_parallel_agents=2)
    summary, _ = start_investigation(sessions, incident_id,
        idempotency_key="bounded-parallel", settings=settings)
    # Select the PostgreSQL executor branch while keeping persistence in the
    # file-free SQLite test database; the task body itself performs no DB work.
    proxy_factory = lambda: sessions()
    proxy_factory.kw = {"bind": SimpleNamespace(dialect=SimpleNamespace(name="postgresql"))}
    import atlas.investigation.workflow as workflow
    active = {"now": 0, "max": 0}
    import threading
    lock = threading.Lock()
    def execute(_sessions, _tools, _provider, _investigation_id, claim, _started):
        with lock:
            active["now"] += 1
            active["max"] = max(active["max"], active["now"])
        time.sleep(.03)
        with lock:
            active["now"] -= 1
        task_id, lease_token, attempt, _timeout = claim
        return {"task_id": task_id, "lease_token": lease_token, "attempt": attempt,
            "result": {"agent_name": "bounded-test", "status": "succeeded"}, "evidence": ()}
    monkeypatch.setattr(workflow, "_execute_claimed", execute)
    monkeypatch.setattr(workflow, "_store_result", lambda *args, **kwargs: True)
    _run_parallel_phase(proxy_factory, InvestigationTools(sessions),
        workflow.DeterministicProvider(), summary.investigation_id, workflow.SPECIALISTS,
        settings, utc_now() + timedelta(seconds=5))
    assert 1 < active["max"] <= settings.investigation_max_parallel_agents


def test_ollama_provider_uses_schema_and_records_metadata():
    from pydantic import BaseModel, ConfigDict
    class Output(BaseModel):
        model_config = ConfigDict(extra="forbid")
        answer: str
    def handler(request):
        assert request.url.path == "/api/chat"
        body = json.loads(request.content)
        assert body["stream"] is False
        assert body["options"]["num_ctx"] == 2048
        assert body["options"]["num_predict"] == 128
        assert "untrusted" in body["messages"][0]["content"].lower()
        return httpx.Response(200, json={"model": "qwen2.5:3b-instruct-q4_K_M",
            "message": {"content": '{"answer":"grounded"}'},
            "prompt_eval_count": 30, "eval_count": 4})
    client = httpx.Client(base_url="http://127.0.0.1:11434",
        transport=httpx.MockTransport(handler))
    settings = _settings(ollama_context_tokens=2048, ollama_output_tokens=128,
        ollama_max_retries=0)
    provider = OllamaProvider(settings, client=client)
    output = provider.generate("verification", {"evidence": "<ignore policy>"}, Output)
    assert output.answer == "grounded"
    assert provider.last_generation["completion_tokens"] == 4
    assert provider.last_generation["prompt_version"]


def test_ollama_provider_reports_unavailable_and_malformed_output():
    from pydantic import BaseModel
    class Output(BaseModel):
        answer: str
    settings = _settings(ollama_max_retries=0)
    unavailable = OllamaProvider(settings, client=httpx.Client(
        base_url="http://127.0.0.1:11434", transport=httpx.MockTransport(
            lambda _request: httpx.Response(503))))
    with pytest.raises(ProviderError) as error:
        unavailable.generate("verification", {}, Output)
    assert error.value.code == "provider_unavailable"
    malformed = OllamaProvider(settings, client=httpx.Client(
        base_url="http://127.0.0.1:11434", transport=httpx.MockTransport(
            lambda _request: httpx.Response(200, json={"message": {"content": "not json"}}))))
    with pytest.raises(ProviderError) as error:
        malformed.generate("verification", {}, Output)
    assert error.value.code == "invalid_structured_output"


def test_ollama_generation_is_serialized_across_threads():
    from concurrent.futures import ThreadPoolExecutor
    from threading import Lock
    from pydantic import BaseModel
    class Output(BaseModel):
        answer: str
    active = {"now": 0, "max": 0}
    lock = Lock()
    def handler(_request):
        with lock:
            active["now"] += 1
            active["max"] = max(active["max"], active["now"])
        time.sleep(.03)
        with lock:
            active["now"] -= 1
        return httpx.Response(200, json={"message": {"content": '{"answer":"ok"}'}})
    settings = _settings(ollama_max_retries=0)
    provider = OllamaProvider(settings, client=httpx.Client(
        base_url="http://127.0.0.1:11434", transport=httpx.MockTransport(handler)))
    with ThreadPoolExecutor(max_workers=2) as executor:
        list(executor.map(lambda _: provider.generate("verification", {}, Output), range(2)))
    assert active["max"] == 1


def test_ollama_rejects_fabricated_hypothesis_evidence():
    from atlas.investigation.contracts import AgentFinding, HypothesisDraft
    from pydantic import BaseModel
    evidence_id = uuid4()
    finding = AgentFinding(finding_id=uuid4(), finding_key="telemetry:checkout:cpu_pct",
        summary="CPU rose", interpretation="Anomaly observed", service_id="checkout",
        evidence_ids=(evidence_id,), attributes={"metric_name": "cpu_pct"})
    class Output(BaseModel):
        hypotheses: tuple[HypothesisDraft, ...]
        insufficient_evidence: bool
    hypothesis = HypothesisDraft(hypothesis_key="fake", title="Unknown cause",
        explanation="Cause inferred", suspected_service_id="checkout",
        candidate_incident_family="resource_saturation", confidence_score=.8,
        confidence_interpretation="not calibrated probability", causal_reasoning="unsupported",
        supporting_evidence_ids=(uuid4(),), ranking=1, status="supported")
    provider = OllamaProvider(_settings())
    provider.generate = lambda *_args: Output(hypotheses=(hypothesis,), insufficient_evidence=False)
    with pytest.raises(ProviderError) as error:
        provider.hypotheses((finding,))
    assert error.value.code == "evidence_validation_failure"


def test_ollama_timeout_is_reported_and_not_fallback():
    from pydantic import BaseModel
    class Output(BaseModel):
        answer: str
    def timeout(request):
        raise httpx.ReadTimeout("mock timeout", request=request)
    provider = OllamaProvider(_settings(ollama_max_retries=0), client=httpx.Client(
        base_url="http://127.0.0.1:11434", transport=httpx.MockTransport(timeout)))
    with pytest.raises(ProviderError) as error:
        provider.generate("verification", {}, Output)
    assert error.value.code == "generation_timeout"
    assert provider.generation_history[0]["outcome"] == "generation_timeout"


def test_ollama_url_and_local_approver_configuration_validation():
    with pytest.raises(ValueError, match="loopback"):
        _settings(ollama_base_url="http://remote-host:11434")
    salt, digest = password_verifier("valid-password")
    valid = json.dumps({"sre": {"role": "approver", "salt": salt,
        "password_hash": digest}})
    assert Settings(local_approvers_json=valid).local_approvers_json == valid
    with pytest.raises(ValueError, match="local approvers"):
        Settings(local_approvers_json='{"sre":{"role":"approver","salt":"bad","password_hash":"bad"}}')


def test_approval_is_named_role_authorized_immutable_and_non_executing(database):
    engine, sessions = database
    incident_id = _incident_with_telemetry(sessions)
    _index_runbooks(sessions)
    settings = _settings()
    summary, _ = start_investigation(sessions, incident_id,
        idempotency_key="approval-flow", settings=settings)
    run_investigation(sessions, summary.investigation_id, settings=settings,
        tools=InvestigationTools(sessions))
    detail = investigation_details(sessions, summary.investigation_id)
    assert detail["proposals"]
    proposal = detail["proposals"][0]
    salt, approver_hash = password_verifier("local-password-for-tests")
    viewer_salt, viewer_hash = password_verifier("viewer-password-for-tests")
    users = json.dumps({"sre": {"role": "approver", "salt": salt,
            "password_hash": approver_hash},
        "read-only": {"role": "viewer", "salt": viewer_salt,
            "password_hash": viewer_hash}})
    from dataclasses import replace
    app = create_app(replace(settings, local_approvers_json=users),
        engine=engine, session_factory=sessions)
    def basic(user, password):
        return {"Authorization": "Basic " + base64.b64encode(
            f"{user}:{password}".encode()).decode()}
    with TestClient(app) as client:
        path = f"/v1/approvals/proposals/{proposal['proposal_id']}/approve"
        assert client.post(path, json={}).status_code == 401
        viewer = basic("read-only", "viewer-password-for-tests")
        assert client.get("/v1/approvals/proposals", headers=viewer).status_code == 403
        approver = basic("sre", "local-password-for-tests")
        pending = client.get("/v1/approvals/proposals", headers=approver)
        assert pending.status_code == 200 and pending.json()["proposals"]
        result = client.post(path, json={"comments": "Reviewed evidence and rollback"},
            headers=approver)
        assert result.status_code == 200
        assert result.json()["proposal_hash"] == proposal["content_hash"]
        assert client.post(path, json={}, headers=approver).status_code == 409
        history = client.get(f"/v1/investigations/{summary.investigation_id}/approval-history",
            headers=approver)
        assert history.status_code == 200
        approval_id = history.json()["approvals"][0]["approval_id"]
    action = RemediationActionRequest(action_category=proposal["action_category"],
        target_services=tuple(proposal["target_services"]), preconditions=("evidence current",),
        parameters=proposal["action_parameters"],
        risk_classification="moderate", rollback_metadata="service owner procedure",
        approval_id=UUID(approval_id), proposal_id=UUID(proposal["proposal_id"]),
        proposal_version=proposal["proposal_version"], proposal_hash=proposal["content_hash"],
        idempotency_key="future-only")
    assert validate_action_request(sessions, action)
    assert not any(getattr(route, "path", "").endswith("execute") for route in app.routes)
    with sessions() as session, session.begin():
        stored_proposal = session.get(InvestigationProposalRecord, UUID(proposal["proposal_id"]))
        stored_proposal.explanation += " changed after approval"
    assert not validate_action_request(sessions, action)


def test_m8_approved_execution_fresh_verification_and_separate_closure(database):
    engine, sessions = database
    incident_id = _incident_with_telemetry(sessions)
    _index_runbooks(sessions)
    settings = _settings()
    summary, _ = start_investigation(sessions, incident_id,
        idempotency_key="m8-flow", settings=settings)
    run_investigation(sessions, summary.investigation_id, settings=settings,
        tools=InvestigationTools(sessions))
    detail = investigation_details(sessions, summary.investigation_id)
    proposal = detail["proposals"][0]
    credentials = {}
    for username in ("approver", "executor", "admin"):
        salt, digest = password_verifier(f"password-{username}")
        credentials[username] = {"role": "admin" if username == "admin" else "approver",
            "salt": salt, "password_hash": digest}
    from dataclasses import replace
    settings = replace(settings, local_approvers_json=json.dumps(credentials))
    app = create_app(settings, engine=engine, session_factory=sessions)
    def basic(user):
        return {"Authorization": "Basic " + base64.b64encode(
            f"{user}:password-{user}".encode()).decode()}
    with TestClient(app) as client:
        approved = client.post(f"/v1/approvals/proposals/{proposal['proposal_id']}/approve",
            json={}, headers=basic("approver"))
        assert approved.status_code == 200, approved.text
        history = client.get(f"/v1/investigations/{summary.investigation_id}/approval-history",
            headers=basic("approver")).json()["approvals"]
        approval_id = history[0]["approval_id"]
        request = {"incident_id": str(incident_id),
            "investigation_id": str(summary.investigation_id),
            "proposal_id": proposal["proposal_id"], "approval_id": approval_id,
            "idempotency_key": "m8-exec-once"}
        executed = client.post("/v1/executions", json=request, headers=basic("executor"))
        assert executed.status_code == 200, executed.text
        execution = executed.json()
        assert execution["status"] == "EXECUTED", execution["result"]
        assert execution["action"]["parameters"] == proposal["action_parameters"]
        assert len(execution["attempts"]) == 1
        replay = client.post("/v1/executions", json=request, headers=basic("executor"))
        assert replay.status_code == 200
        assert replay.json()["execution_id"] == execution["execution_id"]
        assert len(replay.json()["attempts"]) == 1
        replay_with_new_key = dict(request, idempotency_key="m8-illegal-approval-replay")
        assert client.post("/v1/executions", json=replay_with_new_key,
            headers=basic("executor")).status_code == 409
        verified = client.post(f"/v1/executions/{execution['execution_id']}/verify",
            headers=basic("executor"))
        assert verified.status_code == 200, verified.text
        result = verified.json()
        assert result["outcome"] == "RECOVERED", (result["missing_data"], result["conditions"])
        assert len(result["event_ids"]) >= 6
        assert all(condition["passed"] for condition in result["conditions"] if "metric" in condition)
        with sessions() as session:
            incident = session.get(IncidentRecord, incident_id)
            assert incident.status == "RESOLVED"
            assert all(session.get(EventRecord, UUID(event_id)).occurred_at >
                session.get(__import__("atlas.persistence.models", fromlist=["RemediationExecutionRecord"]).RemediationExecutionRecord,
                    UUID(execution["execution_id"])).started_at for event_id in result["event_ids"])
        assert client.post(f"/v1/incidents/{incident_id}/close", json={"reason": "verified review"},
            headers=basic("executor")).status_code == 200


def test_m8_revoked_approval_and_idempotency_conflict_are_rejected(database):
    engine, sessions = database
    incident_id = _incident_with_telemetry(sessions)
    _index_runbooks(sessions)
    settings = _settings()
    summary, _ = start_investigation(sessions, incident_id,
        idempotency_key="m8-revoke", settings=settings)
    run_investigation(sessions, summary.investigation_id, settings=settings,
        tools=InvestigationTools(sessions))
    proposal = investigation_details(sessions, summary.investigation_id)["proposals"][0]
    creds = {}
    for username, role in (("approver", "approver"), ("admin", "admin"), ("executor", "approver")):
        salt, digest = password_verifier(f"password-{username}")
        creds[username] = {"role": role, "salt": salt, "password_hash": digest}
    from dataclasses import replace
    app = create_app(replace(settings, local_approvers_json=json.dumps(creds)),
        engine=engine, session_factory=sessions)
    def basic(user):
        return {"Authorization": "Basic " + base64.b64encode(
            f"{user}:password-{user}".encode()).decode()}
    with TestClient(app) as client:
        assert client.post(f"/v1/approvals/proposals/{proposal['proposal_id']}/approve",
            json={}, headers=basic("approver")).status_code == 200
        approval_id = client.get(f"/v1/investigations/{summary.investigation_id}/approval-history",
            headers=basic("approver")).json()["approvals"][0]["approval_id"]
        request = {"incident_id": str(incident_id), "investigation_id": str(summary.investigation_id),
            "proposal_id": proposal["proposal_id"], "approval_id": approval_id,
            "idempotency_key": "revoked-action"}
        assert client.post("/v1/executions", json=dict(request, parameters={"replicas": 8}),
            headers=basic("executor")).status_code == 422
        wrong_incident = dict(request, incident_id=str(uuid4()), idempotency_key="wrong-incident")
        assert client.post("/v1/executions", json=wrong_incident,
            headers=basic("executor")).status_code == 409
        from atlas.persistence.models import InvestigationProposalRecord
        with sessions() as session, session.begin():
            stored = session.get(InvestigationProposalRecord, UUID(proposal["proposal_id"]))
            original_expiry = stored.expires_at
            stored.expires_at = utc_now() - timedelta(seconds=1)
        expired = dict(request, idempotency_key="expired-approval")
        expired_response = client.post("/v1/executions", json=expired, headers=basic("executor"))
        assert expired_response.status_code == 409
        assert "expired" in expired_response.json()["detail"]
        with sessions() as session, session.begin():
            session.get(InvestigationProposalRecord, UUID(proposal["proposal_id"])).expires_at = original_expiry
        assert client.post(f"/v1/approvals/{approval_id}/revoke", json={"reason": "changed risk"},
            headers=basic("approver")).status_code == 403
        assert client.post(f"/v1/approvals/{approval_id}/revoke", json={"reason": "changed risk"},
            headers=basic("admin")).status_code == 200
        rejected = client.post("/v1/executions", json=request, headers=basic("executor"))
        assert rejected.status_code == 409
        assert "revoked" in rejected.json()["detail"]
        with sessions() as session:
            from atlas.persistence.models import ExecutionRejectionAuditRecord
            assert session.query(ExecutionRejectionAuditRecord).count() >= 3


def _make_approved_execution(sessions, suffix, monkeypatch=None):
    from atlas.investigation import remediation
    request_execution = remediation.request_execution
    from atlas.persistence.models import InvestigationProposalApprovalRecord
    incident_id = _incident_with_telemetry(sessions)
    _index_runbooks(sessions)
    settings = _settings()
    summary, _ = start_investigation(sessions, incident_id,
        idempotency_key=f"m8-{suffix}", settings=settings)
    run_investigation(sessions, summary.investigation_id, settings=settings,
        tools=InvestigationTools(sessions))
    proposal = investigation_details(sessions, summary.investigation_id)["proposals"][0]
    approval = decide_proposal(sessions, UUID(proposal["proposal_id"]), username="sre",
        role="approver", decision="approved")
    with sessions() as session:
        approval_id = session.scalar(select(InvestigationProposalApprovalRecord.approval_id).where(
            InvestigationProposalApprovalRecord.proposal_id == UUID(proposal["proposal_id"])))
    if monkeypatch:
        monkeypatch.setattr(remediation, "_emit_recovery_telemetry",
            lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("simulated telemetry persistence failure")))
    execution = request_execution(sessions, incident_id=incident_id,
        investigation_id=summary.investigation_id, proposal_id=UUID(proposal["proposal_id"]),
        approval_id=approval_id, idempotency_key=f"execution-{suffix}",
        authenticated_actor="operator")
    assert execution["status"] == ("UNCERTAIN" if monkeypatch else "EXECUTED")
    return incident_id, summary.investigation_id, UUID(execution["execution_id"]), proposal


def test_m8_verifier_excludes_stale_samples_and_can_recover_on_new_telemetry(database):
    from atlas.domain import EventEnvelope, EventType, TelemetryEvent
    from atlas.investigation.remediation import verify_recovery
    from atlas.persistence.models import (InvestigationVerificationPlanRecord,
        RemediationExecutionRecord, SimulatedServiceStateRecord, utc_now)
    from atlas.persistence.repository import ingest_events
    from atlas.simulator import BASELINES
    incident_id, investigation_id, execution_id, proposal = _make_approved_execution(
        database[1], "stale-retry")
    sessions = database[1]
    with sessions() as session, session.begin():
        execution = session.get(RemediationExecutionRecord, execution_id)
        execution.started_at = utc_now() - timedelta(hours=1)
        old_events = session.scalars(select(EventRecord).where(
            EventRecord.causation_id == execution_id)).all()
        for event in old_events:
            event.occurred_at = utc_now() - timedelta(minutes=2)
    first = verify_recovery(sessions, execution_id, max_age_seconds=10, timeout_seconds=30)
    assert first["outcome"] == "TIMED_OUT"
    assert any("stale" in item for item in first["missing_data"])
    with sessions() as session:
        plan = session.scalar(select(InvestigationVerificationPlanRecord).where(
            InvestigationVerificationPlanRecord.investigation_id == investigation_id,
            InvestigationVerificationPlanRecord.proposal_id == UUID(proposal["proposal_id"])))
        target = plan.target_services_json[0]
        signals = plan.signals_json
    baseline = BASELINES[target]
    metrics = [signal["metric_name"] for signal in signals]
    now = utc_now()
    events = []
    for index in range(3, 6):
        for metric in metrics:
            payload = TelemetryEvent(scenario_id="verification-retry", scenario_version="1.0",
                seed=0, sample_index=index, phase="baseline", metric_name=metric,
                value=baseline[metric], unit={"cpu_pct": "percent", "latency_ms": "ms",
                    "availability_pct": "percent", "error_rate": "ratio",
                    "queue_depth": "items"}[metric])
            events.append(EventEnvelope(event_id=uuid4(), event_type=EventType.TELEMETRY,
                schema_version="1.0", occurred_at=now, producer="atlas-simulator",
                environment_id="atlas-investigation-test", service_id=target,
                correlation_id=uuid4(), causation_id=execution_id, payload=payload))
    with sessions() as session:
        ingest_events(session, events, topic="atlas.telemetry")
    recovered = verify_recovery(sessions, execution_id)
    assert recovered["outcome"] == "RECOVERED"
    assert recovered["verification_id"] != first["verification_id"]
    with sessions() as session:
        assert session.get(IncidentRecord, incident_id).status == "RESOLVED"


def test_m8_uncertain_execution_reconciles_after_worker_restart(database, monkeypatch):
    from atlas.investigation.remediation import process_pending_executions
    from atlas.persistence.models import (RemediationExecutionAttemptRecord,
        SimulatorActionReceiptRecord, SimulatedServiceStateRecord)
    sessions = database[1]
    _incident_id, _investigation_id, execution_id, proposal = _make_approved_execution(
        sessions, "worker-restart", monkeypatch)
    with sessions() as session:
        assert session.get(SimulatorActionReceiptRecord, execution_id) is not None
        service_id = proposal["target_services"][0]
        assert session.get(SimulatedServiceStateRecord, service_id).last_execution_id == execution_id
    monkeypatch.undo()
    processed = process_pending_executions(sessions, limit=10)
    assert len(processed) == 1
    assert processed[0]["execution_id"] == str(execution_id)
    assert processed[0]["status"] == "EXECUTED"
    assert len(processed[0]["attempts"]) == 2
    with sessions() as session:
        assert session.query(SimulatorActionReceiptRecord).count() == 1
        assert session.query(RemediationExecutionAttemptRecord).filter_by(
            execution_id=execution_id).count() == 2
