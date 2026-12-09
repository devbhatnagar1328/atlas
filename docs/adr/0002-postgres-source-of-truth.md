# ADR 0002: PostgreSQL as source of truth and initial retrieval store

- **Status:** Accepted.
- **Context:** Incident investigation requires transactional joins from telemetry to alerts, evidence, approvals and audit records. The initial corpus and topology are modest.
- **Decision:** Use PostgreSQL for canonical state, full-text retrieval, and pgvector embeddings. Store service edges relationally and use bounded recursive queries.
- **Consequences:** One backup/restore and consistency model; vector and lexical retrieval can be fused without a synchronization pipeline. Very large vector corpora, graph workloads or independent search scaling may eventually justify another store, but no current benchmark demonstrates that need.
