# ATLAS — Autonomous Incident Intelligence & Reliability Engineering Platform

ATLAS is a local-first incident response simulation that connects telemetry ingestion, anomaly detection, ML experimentation, evidence-grounded investigation, human-approved simulated remediation and independent recovery verification.

It explores a practical SRE question: **how can an incident system move from noisy signals to reviewable action without hiding uncertainty or letting a language model operate production systems?**

ATLAS is an engineering portfolio project, not a production-proven service. Its simulated data and offline benchmark results do not establish real-world accuracy.

> **Release validation:** deterministic tests and offline evaluation run locally. Live PostgreSQL/Kafka integration was not verified in the original development environment because its Docker daemon was unavailable; CI defines a dedicated integration job. Ollama generation is optional and was not benchmarked. See [known limitations](docs/known-limitations.md).

## What it demonstrates

- A deterministic microservice topology and repeatable fault scenarios.
- FastAPI ingestion backed by a PostgreSQL transactional outbox, Kafka event delivery, inbox deduplication, bounded retries and dead-letter handling.
- Event-time robust anomaly detection, alert correlation and audited incident state changes.
- Reproducible scikit-learn/XGBoost training and evaluation workflows with MLflow tracking, temporal/run-group validation and explicit leakage controls.
- PostgreSQL full-text + pgvector hybrid retrieval, evidence provenance, historical records and service dependency reasoning.
- A durable supervisor with bounded telemetry, dependency and knowledge specialists; schema-validated local LLM synthesis is optional.
- Named human approval, immutable proposal hashes, separation of approver/executor, allowlisted simulator actions, idempotent execution and fresh telemetry verification.
- Structured logs, trace propagation, Prometheus metrics, six Grafana dashboards, actionable example alerts and dependency-aware health checks.

## System architecture

```mermaid
flowchart LR
  SIM[Fault simulator] --> API[FastAPI]
  API -->|event + outbox transaction| PG[(PostgreSQL / pgvector)]
  PG --> RELAY[Outbox relay]
  RELAY --> K[(Kafka)]
  K --> W[Inbox consumer + detector]
  W --> PG
  W --> ML[Advisory ML: classification, severity, risk]
  ML --> PG
  PG --> SUP[Durable supervisor]
  SUP --> AGENTS[Telemetry / dependency / knowledge agents]
  AGENTS --> RET[Hybrid retrieval: FTS + pgvector + service graph + incident history]
  RET --> SYN[Grounded synthesis, optional local Ollama]
  SYN --> P[Evidence-linked proposal]
  P --> H[Named human approver]
  H --> X[Allowlisted simulator action]
  X --> V[Fresh telemetry verifier]
  V --> PG
  API --> PROM[Prometheus]
  W --> PROM
  API -. OTLP .-> OTEL[Collector]
  W -. OTLP .-> OTEL
  OTEL --> TEMPO[Tempo]
  PROM --> G[Grafana]
  TEMPO --> G
```

The system is a **modular monolith with asynchronous event processing**: domain, ML, retrieval and workflow modules share one Python package and database, while API and worker are separate processes. PostgreSQL is canonical state; Kafka provides the replayable delivery boundary. The service graph is relational because the initial topology is small. Agents are bounded persisted tasks, remediation is simulator-only, and verification reads telemetry independently of agent claims. Kubernetes, Neo4j, a second vector database and Temporal add operational cost without a measured need in this single-machine scope. The trade-offs and architecture decisions are in [docs/architecture.md](docs/architecture.md) and [ADRs](docs/adr/).

## Quick start

Requirements: Python 3.12+, `uv`, Docker Desktop/Compose. The API and worker run natively on macOS; Compose runs PostgreSQL and one Kafka KRaft broker. Ports bind to loopback. Ollama is optional.

```bash
cp .env.example .env
# Replace the two local password placeholders with the same value.
set -a; source .env; set +a
uv sync --locked --extra dev
docker compose up -d --wait postgres kafka
bash scripts/init-topics.sh
uv run alembic upgrade head
```

In separate terminals:

```bash
uv run atlas-api
uv run atlas-worker
```

Submit the deterministic inventory deployment-regression workload:

```bash
uv run atlas-submit-scenario deployment-regression-inventory \
  --api-url http://127.0.0.1:8000 --batch-size 100
curl -fsS http://127.0.0.1:8000/health/ready
```

The complete operator-guided investigation, named approval, simulated rollback, fresh telemetry verification and audited closure walkthrough is [docs/demo.md](docs/demo.md). It runs without Ollama. Follow it on a fresh local demo database because the simulator intentionally reuses stable event IDs and duplicate submissions are deduplicated.

## Example incident lifecycle

1. Simulator emits healthy baseline, deployment context, regression telemetry and recovery windows.
2. API validates the envelope and commits event plus outbox atomically.
3. Relay publishes to Kafka; worker records its inbox transaction and evaluates telemetry. An anomaly produces an alert and correlated incident.
4. Supervisor runs bounded specialists in parallel. Findings point to source events, dependency edges and versioned runbook chunks. Hypotheses retain both supporting and contradicting evidence.
5. Deterministic synthesis or optional local Ollama produces an uncertain, evidence-cited proposal. The model cannot choose arbitrary action parameters or call the executor.
6. A named approver reviews and approves the immutable proposal. A different identity dispatches a single allowlisted simulator action.
7. Independent verification checks fresh unique telemetry across consecutive windows. Only a recovered verification resolves the incident; closure is a separate audited action.

## Technology choices

| Area | Choice | Reason |
|---|---|---|
| API/domain | Python 3.12, FastAPI, Pydantic, SQLAlchemy | Typed contracts and one understandable application boundary |
| Persistence | PostgreSQL, Alembic, pgvector | Transactional source of truth for events, workflows, audit and initial hybrid retrieval |
| Events | Kafka KRaft, transactional outbox/inbox | Demonstrates durable asynchronous delivery and replay without a cloud broker |
| Traditional ML | scikit-learn, XGBoost, MLflow | Strong tabular/time-window baselines and versioned experiments; PyTorch is not needed for this workload |
| Retrieval | PostgreSQL FTS/BM25 path + pgvector, reciprocal-rank fusion | Keeps chunk provenance and relational filters together; vector leg is optional locally |
| GenAI | Ollama local provider, small quantized model candidates | No paid API; deterministic mode remains complete when a model is absent |
| Workflow | Persisted task/attempt rows, leases, retries and fencing | Durable enough for this bounded local workflow without adding Temporal |
| Observability | OpenTelemetry OTLP, custom bounded Prometheus metrics, Grafana, Tempo | Cross-process traces plus low-cardinality operational signals |
| Local environment | Docker Compose profiles | Small core footprint; observability services are optional and model loading is separate |

## Hardware-aware local operation

The target development machine is an Apple M4 with 16 GB unified memory. Core Docker caps are 768 MiB for PostgreSQL and 1.5 GiB for Kafka; Kafka JVM heap is capped at 768 MiB. The optional monitoring profile adds Prometheus, Grafana, Tempo and an OTLP Collector with explicit memory caps. Ollama generation is bounded to one active request and a configurable context/output size.

The configured `qwen2.5:3b-instruct-q4_K_M` tag is a **candidate to test**, not a guaranteed fit or performance claim. Deterministic mode is the baseline. Stop optional monitoring containers when memory is constrained; stop database/Kafka too when doing offline model experiments. Use Activity Monitor, `docker stats`, and Ollama process inspection for actual measurements. See [deployment and resource guidance](docs/deployment.md).

## Evaluation snapshot

Current [unified benchmark artifact](docs/results/unified-evaluation-2026-12-09.json) covers five synthetic scenario families and has manifest SHA-256 `ae06bc942e8dea6dc8d4c1f136e699ef216ccea370609cb96b72485ccb1ecf87`.

| Result | Measured value |
|---|---:|
| Detector macro precision / recall | 0.5124 / 0.75 |
| Detector false alerts | 6.3674 per simulated service-hour (macro mean) |
| Detector event-time delay | 30 seconds in each of five scenarios |
| Alert-rule root-cause top-1 baseline | 0.60 |
| Deterministic multi-agent root-cause top-1 / top-3 | 1.00 / 1.00 |
| Citation validity / supporting evidence coverage | 1.00 / 1.00 |
| Workflow completion | 1.00 |
| Mean deterministic local SQLite investigation latency | 59.367 ms |
| Simulated protocol: execution, idempotency, replay rejection | 1.00 each across five cases |
| Verification outcomes | 5 recovered; false-recovery rate not estimable |

**These are synthetic fixture results, not production accuracy.** Ollama was unavailable during this run. The unified report explicitly marks ML-assisted comparison unavailable because predictions are not wired into the incident investigation path, and single-agent ablation unavailable because no isolated configuration exists. Synthetic protocol approvals do not measure human approval quality.

A separate three-trial local performance probe measured in-memory SQLite/TestClient, no Kafka and no LLM. The run recorded ~2.9k event submissions/s, 0.86 ms median per-event detector processing, 0.80 ms median lexical retrieval, 75.8 ms median deterministic investigation, 13.6 ms simulated execution, 2.9 ms verification, and 113 MB median whole benchmark-process peak RSS. The sandbox denied socket binding, so native API process startup could not be measured. See [method and limitations](docs/performance.md) and [raw result](docs/results/local-performance-2026-12-09.json); these numbers are not capacity guarantees.

## Observability

The API exposes `/health/live`, `/health/ready`, and `/metrics`; the event worker exposes local health and `/metrics` on port 8001; long-running investigator loops expose them on port 8002. Readiness fails for PostgreSQL outage but reports Kafka, both workers, optional Ollama and ML artifact-candidate status separately. Set `ATLAS_OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318` to export W3C-propagated traces. Start dashboards and Tempo only when needed:

```bash
ATLAS_GRAFANA_PASSWORD='choose-a-local-password' \
  docker compose --profile observability up -d prometheus grafana tempo otel-collector
```

Grafana is loopback-only at `http://127.0.0.1:3000`, Prometheus at `http://127.0.0.1:9090`. The development Grafana fallback credential must be replaced on shared machines. Dashboard and alert rationale is in [docs/observability.md](docs/observability.md).

## Tests and CI

```bash
uv run pytest -q
uv run python -m compileall -q src tests migrations
uv run alembic history
uv run alembic upgrade head --sql > /tmp/atlas-schema.sql
docker compose config --quiet
```

The tests do not require a local LLM. PostgreSQL migration and Kafka delivery tests are marked `integration`; set `ATLAS_TEST_POSTGRES_URL` and `ATLAS_TEST_KAFKA_BOOTSTRAP_SERVERS` against disposable local services to run them. The [GitHub Actions workflow](.github/workflows/ci.yml) includes unit/static checks, offline DDL generation, Compose validation and a separate PostgreSQL/Kafka integration job. Run the checks above against the exact revision you plan to release; checked-in offline benchmark results are evaluation artifacts, not test results.

## Security model

In the local default, endpoints bind to loopback. Approval/execution requires named local identities and action is bound to an immutable proposal hash, version, target and allowlisted parameters. The approver cannot execute their own approval. Documents, telemetry and retrieved chunks are untrusted evidence, not instructions. The LLM has no unrestricted tools; independent persisted telemetry determines recovery. Production settings reject default/common database credentials and require bearer authentication for ingestion/workflow mutations plus configured approvers. There is no external identity provider, TLS termination or formal security certification. Review [docs/security-threat-model.md](docs/security-threat-model.md) before exposing any port.

## Repository map

```text
src/atlas/api/              FastAPI routes, contracts, middleware
src/atlas/messaging/        Kafka consumer, outbox, replay, worker
src/atlas/persistence/      SQLAlchemy schema and repository layer
src/atlas/ml/               Features, temporal datasets, training, inference
src/atlas/knowledge/        Chunking, indexing, embeddings, hybrid retrieval
src/atlas/investigation/    Agents, supervisor, provider, approval, execution, verification
migrations/                 Alembic revisions through 0008
knowledge/runbooks/         Versionable local operational documentation corpus
observability/              Prometheus rules, Grafana dashboards, Tempo/OTel configs
docs/                       Architecture, ADRs, demo, runbooks, evaluation, limitations
tests/                      Unit, SQLite-backed and optional live integration tests
```

## Known limitations and next steps

ATLAS has no production service deployment experience, no independent real-incident dataset, no LLM result in the latest benchmark, and no false-recovery oracle. Kafka is a single local broker. The action adapter is simulator-only. ML inference is currently an advisory seam rather than part of the incident workflow. See [known limitations](docs/known-limitations.md) and [recovery procedures](docs/recovery-runbooks.md).

Next work should target externally reviewed labels and a fair, versioned ML/single-agent ablation, then validate measured PostgreSQL/Kafka behavior and local model resource costs. More infrastructure should follow evidence of a need, not stack size.

## License and release status

No license is included. Without an explicit license, others generally receive no permission to reuse, modify, or redistribute the project beyond rights provided by law. Choose a license before public release: MIT is a common simple permissive choice for a portfolio project; Apache-2.0 adds an explicit patent grant. This is a project-owner decision. The repository also needs an owner-configured private vulnerability reporting channel before inviting vulnerability reports. No badges, stars, screenshots, release tags, remote, or publication claims are fabricated here.
