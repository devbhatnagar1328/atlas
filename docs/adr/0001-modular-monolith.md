# ADR 0001: Modular monolith with asynchronous event processing

- **Status:** Accepted for local portfolio scope.
- **Context:** ATLAS needs durable event processing and clear subsystem boundaries, while running on one 16 GB Apple Silicon developer machine without paid infrastructure.
- **Decision:** Keep API, domain logic, ML, RAG and workflow in one Python distribution. Run API and background worker as separate processes. Use PostgreSQL as canonical state and a single Kafka broker for asynchronous telemetry.
- **Consequences:** Shared schemas and transactions simplify evidence and audit consistency. Process boundaries still demonstrate outbox/inbox, consumer recovery, health checks and independent scaling. The local broker is not highly available; the project cannot claim production cluster behavior.
- **Revisit when:** Independent modules need separate deployment/release cadence, measured contention requires scale-out, or multiple workers need broker and database failover testing.
