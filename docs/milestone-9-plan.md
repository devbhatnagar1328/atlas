# ATLAS Milestone 9 — Audit and implementation plan

## Existing capabilities

- M1–M8 domain, deterministic simulator, PostgreSQL/Alembic schema through 0007, and a single Kafka KRaft broker are already implemented. M9 adds revision 0008 for asynchronous trace-context persistence.
- The API uses an outbox transaction; the worker uses an inbox, bounded retries and dead-letter publication. Detection and incident transitions are transaction-backed.
- Offline ML training/evaluation, pgvector/FTS hybrid retrieval, bounded parallel investigation tasks, optional local Ollama generation, approval-bound simulated actions, and fresh-telemetry recovery verification exist.
- JSON logging and lightweight Prometheus text counters exist. There are SQLite-backed/unit tests and optional PG/Kafka integration tests.

## Gaps to close in M9

- Logging is not yet a single configurable, consistently correlated contract across all processes; there is no cross-process trace context.
- Metrics are custom counters without histogram buckets or a dashboard-ready lifecycle surface. Health reports liveness and a database ping but omits safe dependency/worker degradation details.
- There are no Grafana dashboards, actionable alert rules, CI workflow, comprehensive threat/recovery guides, final demo entry point, or reproducible performance report.
- The README remains organized as milestone notes rather than a portfolio landing page. Documentation does not yet consolidate operating instructions, ADRs, limitations and benchmark provenance.
- Security boundaries need a focused review for production-mode configuration, local mutation authentication, safe errors, CORS/network binding, prompt/evidence trust boundaries, and audit coverage.

## M9 implementation sequence

1. Map existing endpoint, worker, metric, workflow, Compose and test behavior; preserve existing interfaces unless a concrete defect requires a change.
2. Add opt-in OpenTelemetry tracing, bounded Prometheus metrics, consistent structured logging and health/readiness dependency semantics.
3. Add small operational dashboards/rules and local deployment profiles that fit the 16 GB Apple Silicon host.
4. Close evidenced security/reliability gaps and add focused failure tests; document exact at-least-once and idempotency guarantees.
5. Add CI quality gates that match configured tools, deterministic demo/runbook entry points, architecture/security/recovery/performance documentation, and rewrite the README as the portfolio front page.
6. Run all environment-independent tests and checks. Attempt live Docker integration once; if unavailable, stop retrying and report exact unvalidated checks with reproducible commands.

## Integration checks requiring live services

- Fresh PostgreSQL startup, `alembic upgrade head` through `20261209_0008`, PostgreSQL-backed readiness, migrations and persistence.
- Kafka startup, explicit topic creation, outbox publication, inbox processing, retries/DLQ, and restart/idempotency behavior.
- Full API-to-simulator-to-investigation-to-approval-to-execution-to-independent-verification run against those services.
- Ollama-specific inference and LLM latency/resource measurements require the local Ollama server/model to be available; deterministic mode remains the required demo path.

## Environment observation

At the time of M9 implementation, the local checkout had no Git metadata. Python 3.12.10 and `uv` were available. The Docker CLI existed, but the daemon socket returned permission denied; live container integration could not be run in that environment. Ollama was installed but its server was not running. These were environment observations from the implementation session, not current release checks.
