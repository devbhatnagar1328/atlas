# Observability guide

## Structured logs

API and worker processes emit one JSON object per record with UTC RFC 3339 `timestamp`, `level`, logger/component and message. Request logs add request ID, trace ID, method, path, status and duration. Domain logs add relevant event, service, incident, investigation, proposal, approval, execution, verification, task and actor IDs. They intentionally omit request bodies, full telemetry payloads, credentials and complete LLM prompts. Exception paths prefer bounded error classifications over driver messages. Set `ATLAS_LOG_LEVEL=DEBUG|INFO|WARNING|ERROR`; use DEBUG only for local diagnosis.

## Metrics

`GET /metrics` exports API/database and API-process counters, gauges and fixed-bucket histograms. The event worker exports at `127.0.0.1:8001/metrics`. Long-running `atlas-investigator work --loop` or `work-executions --loop` exposes its investigation/LLM/retrieval/execution metrics at `127.0.0.1:8002/metrics`; one-shot CLI operations do not open a metrics listener. Histograms use explicit finite buckets and `+Inf`, `_sum`, `_count`. Metrics contain no incident/event/task IDs or dynamic error labels. Process-local counters reset on restart; database-derived backlog and durable totals are gauges refreshed by the API scrape. Prometheus `instance` differentiates process targets.

Key signals include request rate/error ratio/latency; ingestion accepted/rejected/duplicate totals; outbox backlog and blocked rows; Kafka lag/retries/dead letters/processing duration; alert and incident transitions; model availability, degraded prediction and failure counts; retrieval result/degradation/no-answer counts; investigation/LLM durations, failures and tokens when reported; execution outcomes; verification outcomes, missing/stale evidence and duration. Availability gauges from readiness use a fixed set of dependencies.

## Traces

Set `ATLAS_OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318` to enable the local OpenTelemetry SDK exporter. Without it, the SDK is no-op and no telemetry network connection is attempted. Traces use W3C `traceparent`/`tracestate`; the outbox adds Kafka headers and the consumer extracts them before processing. Spans cover HTTP requests, outbox publish, Kafka consume, detection, retrieval, ML inference, investigation, LLM generation, approval, execution and verification. Incident/event identifiers are trace attributes, not metric labels. The configured OTLP exporter is bounded-batch and posts protobuf to the collector's `/v1/traces` endpoint.

Run local stack: start the expanded Compose profile (see [deployment](deployment.md)), then start API and worker with the endpoint variable in their shells. Grafana is loopback-only at `http://127.0.0.1:3000`; Tempo receives traces and supports trace inspection. Prometheus is at `http://127.0.0.1:9090`. Dashboards are provisioned read-only and focus on API health, event pipeline, detection/incidents, ML/retrieval, investigation/LLM, and remediation/verification. Their panels are exploratory; actionable alert thresholds are in `observability/prometheus/alerts.yml`.

Alerts use sustained backlog, actual dead-letter growth, nontrivial 5xx ratio, repeated persisted investigation failures, execution failure spikes and verification timeouts. Review thresholds against actual local traffic before paging policies; these rules are local operational examples, not production SLOs.

## Health semantics

- `GET /health/live`: the process can answer HTTP.
- `GET /health/ready`: PostgreSQL is required and failure returns 503. Kafka, worker, optional Ollama and ML artifact-candidate availability are reported in `components`. Kafka/worker loss is degraded, not a failed API readiness check: the database outbox can durably accept events while asynchronous processing recovers. `retrieval` is database-backed; vector retrieval can still degrade to lexical-only when the embedder is absent.
- Event worker `/health/live` and `/health/ready` are served on port 8001. Investigator worker health is served on port 8002 while its durable loop is running. Worker readiness is set only after its database ping and Kafka consumer setup; investigator loop starts only after a database ping.

The API health response contains safe dependency status only, not connection strings, hostnames from arbitrary payloads, credentials or exception text.
