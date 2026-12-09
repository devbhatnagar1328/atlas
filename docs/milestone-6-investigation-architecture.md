# Milestone 6: Durable Investigation Architecture

## Scope and reuse

This workflow investigates persisted `IncidentRecord` rows. It reuses incident
and alert joins, normalized `EventRecord` telemetry columns, detection and
prediction records, relational service/dependency tables, and the Milestone 5
`KnowledgeRetriever`. It adds workflow records and a separate process entry
point; it does not alter Kafka ingestion or run inside the Kafka transaction.

No LLM is loaded in this milestone. A provider protocol labels execution as
`deterministic`; a deterministic provider powers reproducible synthesis and
proposal decisions. A local Ollama adapter is reserved for Milestone 7. The
agents are bounded, typed investigator components with read-only tool access,
not open-ended autonomous loops. Relational PostgreSQL task leases and
idempotent writes meet this workload's durability needs; LangGraph and Temporal
would add operational machinery without a current requirement for distributed
workflow features beyond the existing database.

## Workflow states and transitions

The supervisor owns the investigation state. Persisted states are:

```text
CREATED -> TRIAGING -> INVESTIGATING -> SYNTHESIZING
         -> RECOMMENDING -> COMPLETED
                    \-> WAITING_RETRY -> INVESTIGATING
                    \-> PARTIALLY_FAILED -> WAITING_RETRY
                    \-> FAILED
Any non-terminal state -> CANCELLED
```

`TRIAGING` validates incident eligibility and persists the three independent
specialist tasks. `INVESTIGATING` runs telemetry, dependency, and knowledge
tasks. Required tasks must each succeed or reach a recorded terminal failure
before synthesis begins. A retryable task moves the workflow to
`WAITING_RETRY`; exhausted specialist failures produce `PARTIALLY_FAILED` and
retain completed evidence. A human/API retry can re-queue eligible tasks.
`SYNTHESIZING` validates citations and evidence relationships before writing
ranked hypotheses. With insufficient evidence, it records that outcome and
skips action proposals. Otherwise remediation proposals and verification
plans are persisted in `RECOMMENDING`. `COMPLETED`, `FAILED`, and `CANCELLED`
are terminal. The transition function validates every edge and writes an
audit row in the same database transaction.

## Persistence and recovery

The investigation row stores incident identity, idempotency key, workflow
version/state, deadlines, result summary, provider/mode, and lifecycle times.
Agent tasks have a stable `(investigation, agent, task key)` identity, state,
attempt count, due time, lease owner/token/expiry, and compact latest result.
Each attempt is append-only and records status, timestamps, provider, safe
error code, tool count, and bounded structured output. Evidence, hypotheses,
their support/contradiction links, proposals, verification plans, tool-call
metadata, and workflow audit entries are normalized records with foreign keys.

Task creation and the initial state transition are one transaction. A worker
leases a bounded batch with PostgreSQL `FOR UPDATE SKIP LOCKED`, then executes
read-only work outside the claim transaction. A lease token fences stale
workers from committing after reassignment. A completed task result and its
evidence are committed atomically; stable IDs and uniqueness constraints make
redelivery idempotent. Expired leases return to retry eligibility on worker
startup. This is at-least-once task execution, not exactly-once execution.

The first implementation uses one short-lived investigator process with a
configurable small thread pool (default three) and a per-investigation
deadline. The existing event consumer remains separate. Per-task timeout and
retry bounds prevent long or repeatedly failing investigations from consuming
unbounded resources. A graceful stop leaves leases durable for later recovery.

## Agent responsibilities and tool boundary

* **Supervisor:** creates tasks, checks transitions, coordinates phases,
  records missing specialist results, and owns all workflow changes.
* **Telemetry investigator:** queries normalized metrics for the incident
  environment and a bounded time/service scope, compares pre-incident and
  incident windows, includes anomaly alerts, and returns facts with event IDs.
* **Dependency investigator:** reads bounded service/dependency rows and
  reports graph paths and impacted service relationships.
* **Knowledge investigator:** calls hybrid retrieval with service/environment
  filters and a fixed result cap; preserves chunk IDs, hashes, trust class,
  and citations. Retrieved text remains inert data.
* **Root-cause synthesizer:** applies deterministic evidence and contradiction
  rules; it does not receive simulator labels. Confidence is an ordinal
  evidence-strength score, not a calibrated probability.
* **Remediation recommender:** proposes a non-executable, unapproved action
  only when evidence is sufficient and trusted guidance is available.
* **Verification planner:** stores measurable future checks; it does not read
  post-investigation telemetry or claim recovery.

Typed, allowlisted tools expose incident/alert context, bounded telemetry,
advisory prediction metadata, service/dependency information, filtered
knowledge search, source provenance validation, and historical/change
lookups. Tools enforce environment, incident time range, service count, result
size, and latency limits and record invocation metadata. There is no arbitrary
SQL, shell, unrestricted filesystem, or network tool.

Simulator event payloads are a special risk: scenario IDs, seeds, phases, and
some descriptions encode evaluator ground truth. Runtime tools only select
normalized telemetry columns and allowlisted operational change fields. They
exclude synthetic scenario records from historical/change retrieval. The
offline evaluator alone loads the scenario label manifest.

## Evidence and hypotheses

Every evidence row belongs to one investigation and references an existing
source by type and stable source ID. It stores a bounded normalized summary,
hash/version when available, service/environment, observation time, evidence
class, finding supported, and citation/provenance. Raw event payloads are not
copied. Before persistence, source IDs and hashes are checked against their
event, alert, prediction, dependency, or knowledge records. Knowledge citations
must resolve to the exact indexed version and chunk.

Hypothesis-evidence links use explicit `supports` and `contradicts` relations.
Validation rejects evidence from another investigation, unsupported IDs,
invalid excerpts, and cross-incident source references. Ranking considers
independent supporting signals and visible contradictions. Weak or missing
evidence yields `inconclusive` and an explicit insufficient-evidence result.
Every returned hypothesis exposes both sides and its assumptions and gaps.

## Provider, API, CLI, and security

The provider protocol accepts typed evidence and returns typed candidate
outputs with provider/model/prompt metadata. Milestone 6 installs only a
deterministic provider and labels it as such; it is not presented as LLM
output. Model output never changes state directly, and all citations pass the
same database validation. Ollama inference, token budgeting, and prompt
versioning are added with the provider in Milestone 7.

The API creates/reuses an investigation by idempotency key, returns status,
tasks, evidence, hypotheses, proposals, and verification plans, and supports
retry/cancel. It does not execute work in a web request. A separate
`atlas-investigator` CLI starts/runs deterministic investigations, inspects
state and evidence, retries eligible work, and safely cancels. Since current
ATLAS has no user identity or RBAC framework, investigation mutations use an
optional configured bearer token and remain loopback-only by default; this is
local development access control, not enterprise identity/RBAC.

## Evaluation and observability

The offline benchmark runs the rule-based baseline and deterministic
specialist workflow over the five existing scenario families. Runtime agent
inputs omit labels. The report records scenario/data manifest, contract and
provider versions, top-1/top-3 localization/family results, evidence and
citation validity, contradictions, insufficient-evidence cases, proposal
safety/relevance, completion/retry behavior, latency, and tool counts. With
five scenarios, metrics are descriptive only.

Structured logs and counters include investigation, incident, task, agent,
provider mode, task latency, retries, timeouts, result counts, and failures.
They exclude prompts, secrets, full event payloads, and raw traces. Existing
process-local metric conventions are reused; durable workflow state remains
the source of truth for counts after restart.
