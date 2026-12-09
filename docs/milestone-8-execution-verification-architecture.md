# Milestone 8: Controlled Execution and Recovery Verification

## Architecture decision

M8 adds execution as a separately authorized service behind the existing M7 proposal and approval records. The agent workflow can create a proposal and a verification plan, but it cannot call the simulator adapter. The execution request carries an immutable snapshot of the proposed action and references the existing approval, proposal, investigation, and incident. Execution re-reads and locks those records, recomputes the canonical proposal hash, validates the named approver's stored authorization context and role, expiration/revocation, exact target and parameters, incident binding, preconditions, and idempotency key before creating an execution intent.

The current simulator is a deterministic finite event generator, not a mutable service runtime. M8 therefore adds a tiny database-backed simulated runtime adapter with explicit per-service deployment/configuration/replica/queue state. Only five bounded operations are supported: rollback to a catalogued version, restart, scale within a low replica limit, restore a catalogued configuration, and clear a queue when a queue is present. No command, URL, SQL, or arbitrary simulator interface is accepted. Adapter state changes are idempotent by execution ID. It emits fresh ordinary telemetry through the existing event persistence and consumer/detection path. Runtime execution and verification do not read scenario labels, fault phases, or expected outcomes.

## Durability and failure model

Execution intent and a `PENDING` state are committed before calling the adapter. A worker claims an execution with a lease/fencing token, then calls the adapter outside the database transaction. The adapter stores its idempotency receipt alongside simulated state. A successful receipt can be reconciled after process restart; a call whose outcome cannot be proven is `UNCERTAIN` and is never blindly retried. This is at-least-once dispatch with idempotent effect, not a claim of exactly-once execution. Approval and action snapshot hashes are retained in append-only audit/attempt rows. The caller's idempotency key and approval ID are unique; same-key/same-action requests return the existing execution, while same-key/different-action requests conflict.

## State and lifecycle

Execution states: `PENDING -> VALIDATING -> APPROVED_FOR_EXECUTION -> EXECUTING -> EXECUTED`, with `REJECTED`, `FAILED`, `TIMED_OUT`, `CANCELLED`, `PARTIALLY_COMPLETED`, and `UNCERTAIN` outcomes represented in the durable contract. An intent that waits more than 15 minutes before dispatch times out without calling the adapter. Every actual transition is audited. An execution failure never resolves an incident. Approval advances an investigated `OPEN` incident through `TRIAGED -> INVESTIGATING -> REVIEW_REQUIRED`; only `REVIEW_REQUIRED` is eligible to enter `MITIGATING`. A completed action moves to `VERIFYING`. Verification outcome is a separate durable record. Only `RECOVERED` permits `VERIFYING -> RESOLVED`; `CLOSED` remains a separately authenticated, audited operation. Recurrence continues through the existing detector transition to `OPEN`.

## Independent verification

Verification reads only persisted telemetry events whose occurrence time is after execution dispatch and whose event IDs and sample windows are distinct. It uses the persisted investigation plan when present: target signals, thresholds, minimum sample count, maximum telemetry age, required consecutive windows, observation duration, and timeout. Otherwise it applies versioned service-specific simulator baselines. Missing, stale, or insufficient data is `INCONCLUSIVE`; mixed signal recovery is `PARTIALLY_RECOVERED`; any sustained failed condition is `NOT_RECOVERED`; elapsed deadline without adequate evidence is `TIMED_OUT`. Event references, condition evaluations, thresholds, plan ID, algorithm version, and observation bounds are persisted. The adapter response is never accepted as recovery evidence.

For a fast local demonstration, the simulator advances a virtual observation sample index and writes three telemetry windows without waiting three real 10-second intervals. The verifier still evaluates persisted event records and rejects anything older than its configured freshness limit. This deterministic fast-forward demonstrates contracts and recovery logic, not real service recovery time.

## Resource and operational limits

The implementation uses the existing SQLAlchemy/PostgreSQL storage and SQLite test fallback; no new broker, workflow engine, graph database, or model is introduced. A bounded synchronous service method is invoked by the API/CLI; persistence supports restart reconciliation and can later be driven by the existing worker pattern. Tests require no Docker. PostgreSQL/Kafka remain optional integration checks. This is a simulated control plane and makes no claim to operate real infrastructure.
