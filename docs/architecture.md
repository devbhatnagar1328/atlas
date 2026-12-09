# ATLAS system architecture

ATLAS is a local-first **modular monolith with asynchronous event processing**. API routes, domain services, ML, retrieval and workflow code share one Python package and one PostgreSQL source of truth. Separate API and worker processes isolate request latency from Kafka relay and consumer work. Kafka carries at-least-once telemetry deliveries; PostgreSQL transactions, the outbox/inbox and durable workflow rows provide recovery boundaries.

```mermaid
flowchart LR
  SIM[Deterministic service simulator] --> API[FastAPI ingestion API]
  API -->|canonical event + outbox transaction| PG[(PostgreSQL + pgvector)]
  PG --> RELAY[Outbox relay]
  RELAY --> K[(Kafka telemetry.events)]
  K --> WORKER[Consumer + inbox]
  WORKER --> DET[Robust anomaly detector]
  DET -->|alerts, incidents, history| PG
  PG --> WF[Durable investigation workflow]
  WF --> TEL[Telemetry agent]
  WF --> DEP[Dependency agent]
  WF --> RAG[Knowledge agent: FTS + vector]
  TEL --> SYN[Evidence-grounded synthesis]
  DEP --> SYN
  RAG --> SYN
  SYN -->|optional local Ollama, schema validated| PG
  SYN --> PROP[Allowlisted proposal]
  PROP --> HUMAN[Named approver]
  HUMAN --> EXEC[Approval-bound simulator adapter]
  EXEC --> VERIFY[Fresh telemetry verifier]
  VERIFY -->|audit and lifecycle| PG
  API --> METRICS[Prometheus scrape]
  WORKER --> METRICS
  API -. OTLP HTTP .-> OTEL[Collector]
  WORKER -. OTLP HTTP .-> OTEL
  OTEL --> TEMPO[Tempo]
  METRICS --> GRAFANA[Grafana]
  TEMPO --> GRAFANA
```

## Boundaries and decisions

- **PostgreSQL is the source of truth.** It stores canonical events, service edges, incident history, investigation work and results, evidence provenance, approvals, execution receipts and verification. Search starts with PostgreSQL full-text search and pgvector to keep joins and provenance in one transactional system.
- **Kafka is used for the telemetry stream and replay boundary.** A single KRaft broker is sufficient to demonstrate durable queues, consumer offsets and replay. Replication factor one is not broker high availability. The outbox makes API acceptance independent of immediate Kafka availability; the inbox makes redelivery safe.
- **The service dependency graph stays relational.** The initial topology is small, versioned and queried with bounded recursive SQL. There is no measured graph traversal requirement that warrants Neo4j.
- **Agents are bounded workflow tasks, not autonomous processes.** PostgreSQL task rows store claims, leases, attempts and outputs. The supervisor schedules telemetry, dependency and knowledge specialists in parallel; synthesis, recommendation and verification planning follow their evidence. The LLM receives no unrestricted tools.
- **Remediation remains simulated and approval-bound.** A local adapter accepts a fixed allowlist, exact approved proposal hash, distinct executor identity and durable idempotency key. No shell, arbitrary HTTP or production service control is exposed.
- **Recovery is determined independently.** A versioned verifier reads fresh, unique persisted telemetry after execution, checks required signal thresholds across consecutive windows, then updates incident state. Agent text cannot declare recovery.
- **No Temporal initially.** The persisted task/execution state, lease expiry, retry schedule, fencing token and reconciliation receipt cover the finite local workflow. Introduce a workflow engine only if measured operations need scheduling, cross-process timers or operational inspection that these rows cannot safely provide.
- **No Kubernetes.** The product is a single-machine simulation with two native Python processes and a few local containers. Compose gives enough process and dependency lifecycle control.
- **No separate vector database.** pgvector, FTS and relational provenance meet current scale and retrieval evaluation needs. A separate store would add synchronization and backup complexity before a bottleneck exists.

## Event and incident flow

1. The API validates the event contract and writes `events` plus `outbox` in one database transaction. Duplicate `event_id` plus identical content is accepted idempotently; a different payload at the same ID conflicts.
2. The relay claims leased rows and publishes keyed Kafka records. Broker confirmation precedes marking the outbox record published. A crash between those steps can publish a duplicate.
3. The serial consumer validates and processes a record, writes its `inbox` marker and detection output in one transaction, then commits the Kafka offset. A failed offset commit stops the consumer; redelivery is recognized by the inbox.
4. The detector maintains event-time rolling robust baselines and persists results, alerts, incident associations and append-only lifecycle rows.
5. A supervisor creates an idempotent investigation and bounded specialist tasks. Evidence records point to immutable source references/hashes. Hypotheses link to supporting and contradicting evidence; proposals cite the same evidence IDs.
6. A named operator approves or rejects the immutable proposal version/hash. A different authorized identity requests execution. The adapter stores an action receipt so uncertain outcomes can be reconciled rather than replayed blindly.
7. The verifier reads persisted post-action telemetry; only `RECOVERED` can move `VERIFYING` to `RESOLVED`. Human closure is a separate audited transition.

## Persistence and retention

Migrations `20261207_0001` through `20261209_0008` define service topology, event/outbox/inbox, detection and incidents, ML predictions, knowledge versions/chunks/embeddings, investigations/evidence, approvals, simulator actions, verification audit, and nullable W3C trace context on outbox and incident records. PostgreSQL JSONB retains versioned payload snapshots where flexible structured data is required; identifiers and state transitions remain relational and constrained. The local broker keeps telemetry for 24 hours and dead letters for 7 days. PostgreSQL currently retains incident and audit history without automated pruning; local volume cleanup is an explicit operator action.

Evidence is immutable within an investigation and identifies source type, source ID, content hash, citation and trust level. Runbook content is untrusted input: it can support a recommendation but cannot amend policy or action allowlists. The system records historical incident and execution records rather than mutating them into a current-only snapshot.

## State and recovery design

Incident transitions are validated in `atlas.detection.transition_incident` and appended in the same transaction. Investigation tasks and execution attempts use database leases; stale leases can be reclaimed and fenced. Delivery is at least once; idempotency is implemented at event ID, inbox key, investigation idempotency key, action execution ID/receipt, and verifier outcome level. None of this is end-to-end exactly-once processing.

See [Milestone 6](milestone-6-investigation-architecture.md), [Milestone 7](milestone-7-local-llm-approval-architecture.md), [Milestone 8](milestone-8-execution-verification-architecture.md), [security](security-threat-model.md), [observability](observability.md), and [recovery procedures](recovery-runbooks.md).
