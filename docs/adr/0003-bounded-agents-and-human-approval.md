# ADR 0003: Bounded investigation and approval-bound simulated actions

- **Status:** Accepted.
- **Context:** The project should demonstrate useful GenAI and controlled remediation without allowing model output to execute arbitrary actions.
- **Decision:** Persist specialist tasks in the existing workflow tables; use typed structured outputs and fixed tools. The supervisor owns state transitions. The LLM only explains supplied evidence and its output is schema-, citation- and action-allowlist-validated. A separately authenticated human must approve an immutable proposal; a different authorized identity dispatches it to the simulator. Independent persisted telemetry determines recovery.
- **Consequences:** More explicit state and human checkpoints, with no autonomous production control. Workflow execution is reproducible and auditable. Natural-language output quality remains model-dependent and is evaluated separately from deterministic protocol guarantees.
