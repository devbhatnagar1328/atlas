# Known limitations and future work

- All scenario data, labels, retrieval judgments and root-cause expectations are synthetic. High scores indicate agreement with those fixtures, not production accuracy.
- ML models are trained/evaluated offline, but no trained ML prediction is presently wired into the incident investigation path or unified scenario evaluator. The service health endpoint reports validated artifacts as optional availability only.
- The unified comparison currently has no isolated single-agent ablation. Ollama was unavailable in the M9 local run, so its latency/quality are unmeasured.
- The five deterministic agent specialists share one supervisor and tools, but benchmark results are produced by a compact synthetic corpus/runbook set. No enterprise corpus or independent human adjudication set exists.
- A single local Kafka broker has replication factor one. Compose demonstrates event processing and restart contracts, not broker failover, multi-zone availability or production throughput.
- The API/workers are native local processes; CI has an optional live integration job, but no cloud or production deployment experience is claimed.
- Authentication is local named PBKDF2 identities and an optional shared mutation bearer secret. There is no enterprise identity provider, TLS termination, multi-tenant isolation, fine-grained service policy or cryptographically tamper-evident audit chain. Put a trusted gateway and managed identity in front before shared exposure.
- The simulator adapter is the only executor. It must not be represented as a safe production-remediation integration.
- Recovery telemetry is generated from the deterministic simulator's model. The benchmark lacks a separate persistent-fault oracle, so false-recovery rate cannot be estimated.
- The initial performance result uses in-memory SQLite and an in-process ASGI client. It does not characterize Postgres, Kafka, Docker Desktop overhead, Ollama or multi-user load.
- Local retention is intentionally simple: broker topic retention is bounded; PostgreSQL incident/evidence/audit rows have no automated archival or data-deletion scheduler.

Future work should be driven by held-out externally reviewed datasets, a measured production-shaped bottleneck, or a clear operational need. Candidates include joining calibrated ML advisory predictions into investigations, a fair single-agent vs multi-agent ablation, human-labeled retrieval and root-cause evaluations, and more formal schema compatibility checks. Kubernetes, Neo4j, another vector store, Temporal, paid APIs and real remediation remain out of scope without such evidence.
