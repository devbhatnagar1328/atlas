# Flagship end-to-end demo

This deterministic walkthrough uses the **inventory deployment regression**, real local PostgreSQL and Kafka, the FastAPI API, the worker, deterministic agents, PostgreSQL FTS runbooks, an actual named human approver, the allowlisted simulator action and persisted telemetry verification. Ollama is not required. A trained ML model is optional; this checkout has no validated artifact, so readiness reports it unavailable and the project does not invent a prediction.

The simulator's timestamps and IDs are fixed. Run against a fresh local `atlas_demo` database (or reset only that database) to avoid its intentional event-id deduplication. The Kafka broker/topic is real local infrastructure; the service undergoing rollback is a deterministic database-backed simulator, not a production microservice.

## 1. Start and prepare the local data plane

```bash
cp .env.example .env
# Replace the two password placeholders with the same local password.
set -a; source .env; set +a
uv sync --locked --extra dev
docker compose up -d --wait postgres kafka
bash scripts/init-topics.sh
docker compose exec -T postgres psql -U atlas -d postgres \
  -c 'CREATE DATABASE atlas_demo'
export ATLAS_DATABASE_URL="postgresql+psycopg://atlas:${ATLAS_POSTGRES_PASSWORD:-atlas}@127.0.0.1:5432/atlas_demo"
export ATLAS_KAFKA_BOOTSTRAP_SERVERS='127.0.0.1:9092'
export ATLAS_INVESTIGATION_PROVIDER=deterministic
uv run alembic upgrade head
uv run atlas-knowledge ingest-runbooks --lexical-only
```

Create two separate named local identities; the approver cannot execute their own approval:

```bash
uv run atlas-investigator hash-approver-password --username incident-approver
uv run atlas-investigator hash-approver-password --username incident-executor
```

Copy each generated salt/hash into `ATLAS_LOCAL_APPROVERS_JSON` in this shape (replace every placeholder with the command output):

```bash
export ATLAS_LOCAL_APPROVERS_JSON='{"incident-approver":{"role":"approver","salt":"<salt>","password_hash":"<hash>"},"incident-executor":{"role":"approver","salt":"<salt>","password_hash":"<hash>"}}'
```

Start `uv run atlas-api` and `uv run atlas-worker` in separate terminals with those exported variables. Check `/health/live` and `/health/ready`; a missing ML artifact or Ollama is optional. Kafka and worker component states should be reachable/ready.

## 2. Ingest the regression and wait for detection

```bash
uv run atlas-submit-scenario deployment-regression-inventory \
  --api-url http://127.0.0.1:8000 --batch-size 100
```

The stream contains baseline windows, deployment/change context, fault telemetry and recovery windows. The HTTP API writes canonical event plus outbox rows. The worker relays to Kafka, records inbox markers, and runs detection transactionally. Wait until the `atlas-local` inventory incident exists:

```bash
docker compose exec -T postgres psql -U atlas -d atlas_demo -Atc \
  "SELECT i.incident_id FROM incidents i JOIN incident_services s USING (incident_id) WHERE i.environment_id='atlas-local' AND s.service_id='inventory' ORDER BY i.first_observed_at DESC LIMIT 1"
```

Copy the printed UUID as `INCIDENT_ID`. `GET /metrics` should show accepted/published/processed event totals, outbox backlog returning to zero, consumer lag and a newly generated alert. In the API logs, retain the request/trace IDs when following one event; Kafka `traceparent` carries the same trace across publication and consumption when the observability profile is enabled.

Check model availability honestly:

```bash
curl -fsS http://127.0.0.1:8000/health/ready
```

If `ml_models` is `unavailable_optional`, no model prediction is displayed as a confident negative. Train/evaluate a candidate via `uv run atlas-ml train`; only a validated selected artifact can be loaded by the advisory inference seam. ML-assisted inference is not yet wired into this incident investigation request path, which the evaluation report calls out.

## 3. Investigate and inspect grounded evidence

```bash
export INCIDENT_ID='<incident-uuid>'
uv run atlas-investigator start --incident-id "$INCIDENT_ID"
uv run atlas-investigator run --incident-id "$INCIDENT_ID"
```

The run prints the completed investigation. Inspect it by the returned investigation UUID:

```bash
export INVESTIGATION_ID='<investigation-uuid>'
uv run atlas-investigator evidence --investigation-id "$INVESTIGATION_ID"
uv run atlas-investigator hypotheses --investigation-id "$INVESTIGATION_ID"
uv run atlas-investigator proposals --investigation-id "$INVESTIGATION_ID"
```

Compare supporting and contradicting event, dependency and runbook evidence; check source hashes/citations and proposal uncertainty, target, risk, rollback and fixed action. The offline default is deterministic. In Ollama-enabled mode, use the same investigation explicitly with `--provider ollama`; malformed/unavailable output fails visibly instead of silently switching providers.

## 4. Approve, execute, verify and close

Copy a pending proposal UUID as `PROPOSAL_ID`. An authorized human explicitly approves the reviewed proposal through the local API. Curl prompts for the approver password if only the username is supplied:

```bash
export PROPOSAL_ID='<proposal-uuid>'
curl -fsS --user incident-approver \
  -H 'Content-Type: application/json' \
  -d '{"comments":"Reviewed cited evidence, blast radius, and rollback plan."}' \
  "http://127.0.0.1:8000/v1/approvals/proposals/$PROPOSAL_ID/approve"
```

Find the immutable approval UUID from the history endpoint:

```bash
curl -fsS --user incident-approver \
  "http://127.0.0.1:8000/v1/investigations/$INVESTIGATION_ID/approvals"
```

Then submit execution as the second identity, process the durable intent, independently verify fresh unique telemetry, and close only after the recovered result:

```bash
export APPROVAL_ID='<approval-uuid>'
uv run atlas-investigator execute --username incident-executor \
  --incident-id "$INCIDENT_ID" --investigation-id "$INVESTIGATION_ID" \
  --proposal-id "$PROPOSAL_ID" --approval-id "$APPROVAL_ID" \
  --idempotency-key "demo-$INCIDENT_ID"
uv run atlas-investigator work-executions --limit 10
uv run atlas-investigator recovery-status --incident-id "$INCIDENT_ID"
uv run atlas-investigator verify --username incident-executor --execution-id '<execution-uuid>'
uv run atlas-investigator recovery-status --incident-id "$INCIDENT_ID"
uv run atlas-investigator close-incident --username incident-approver \
  --incident-id "$INCIDENT_ID" --reason 'Verified against fresh post-action telemetry.'
```

The proposal approval only permits a constrained simulator action. The verifier reads persisted post-action samples, applies the versioned signal checks, and controls `VERIFYING -> RESOLVED`. Closure is separate. Reusing the same idempotency key returns the same durable execution; an approval replay with another key is rejected.

## Architecture sequence

```mermaid
sequenceDiagram
  participant S as Simulator
  participant A as API
  participant D as PostgreSQL
  participant R as Outbox relay
  participant K as Kafka
  participant W as Worker/detector
  participant I as Investigation supervisor
  participant H as Human approver
  participant X as Simulator executor
  participant V as Independent verifier
  S->>A: deterministic event batches
  A->>D: event + outbox transaction
  R->>K: publish with trace context
  K->>W: at-least-once delivery
  W->>D: inbox + alert/incident transaction
  I->>D: bounded tasks, findings, evidence, proposal
  H->>D: approve immutable proposal hash
  X->>D: consume approval, action receipt, fresh telemetry
  V->>D: verify consecutive fresh signals
  D-->>V: recovery outcome and lifecycle audit
```

## Troubleshooting

- **API not ready:** PostgreSQL must be healthy and migrated. Kafka/worker degradation is reported separately; outbox backlog can accumulate safely while they recover.
- **No inventory incident:** Check `atlas_consumer_lag_records`, inbox totals and outbox backlog. Confirm topic creation and worker health. A scenario previously ingested into the same DB has stable event IDs and is deduplicated; use a fresh demo database.
- **No actionable proposal:** Ensure runbooks were indexed and inspect the evidence/hypotheses for missing independent support. Do not weaken confidence thresholds just to force an action.
- **Ollama/model absent:** Deterministic mode remains expected. Check `uv run atlas-investigator provider-health`; do not assume the configured model tag is downloaded.
- **Verification inconclusive:** Check new telemetry ingestion and freshness. An inconclusive/timeout state must not be called recovered or closed.
- **Docker daemon unavailable:** Start Docker Desktop once and rerun core setup. If the daemon socket is inaccessible, use the SQLite unit/evaluation workflows and report the PostgreSQL/Kafka demo as not run; do not claim Kafka integration from SQLite tests.
