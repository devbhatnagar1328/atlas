# Milestone 7: Local LLM and Human Approval Architecture

## Provider and generation boundary

Keep the M6 `InvestigationProvider` seam. Add an Ollama HTTP provider using
`/api/chat` with JSON-schema-constrained responses, bounded connect/read timeout,
context and output limits, and one process-wide generation semaphore. Ollama is
loopback-only by default. Health/model checks are explicit; configured Ollama
mode fails visibly when unavailable and never switches to deterministic or paid
providers. Deterministic mode remains opt-in for tests and repeatable runs.
Use a small quantized model as a candidate only; benchmark the exact installed
tag on the M4 before drawing memory/latency conclusions. No model download is
part of tests.

Defaults are 30 seconds per HTTP request, 2,048 context tokens, 384 output
tokens, 6,000 serialized prompt characters, one internal retry, and a single
active generation. Ollama investigations receive a task timeout and total
deadline derived from those limits (still capped at ten minutes). These bounds
are configurable and may require adjustment after local timing.
`qwen2.5:3b-instruct-q4_K_M` is a test candidate, not a fit or performance
promise.

## Prompts, provenance, and structured results

Version prompts by agent. Pass only bounded, typed findings/evidence, not raw
database rows or payloads. Retrieved text is wrapped as untrusted quoted data
and cannot supply policy or tools. Models have no tools and cannot select state
transitions. Parse only JSON, validate with strict Pydantic schemas, then check
all evidence IDs, service names, dependency edges, categories, and per-proposal
fields against the current investigation and catalog before persistence.
Confidence remains a heuristic ordinal score; missing information and
contradictions remain explicit. Invalid grounded output is retried only within
task limits, then recorded as a typed failed/degraded result.

Each provider generation is recorded with attempt, agent, prompt version,
provider/model, optional model digest, duration, token usage, outcome/error
category, and output hash; prompt bodies and credentials are not logged. The
generation call happens outside DB transactions. Existing leases and fencing
protect persisted results. LLM semaphore defaults to one; retrieval embeddings
remain lazy and optional.

## Approval identity and immutability

M6's optional shared bearer key is insufficient for approval identity/roles.
Add local named users configured with PBKDF2-HMAC-SHA256 password verifiers and
roles in environment configuration. Approval endpoints require HTTP Basic
credentials, compare derived hashes in constant time, and require the
`approver` role. This is a single-host development identity boundary, not an
enterprise SSO replacement; bind the API to loopback. Never log Authorization
headers. Persist immutable proposal version/hash and append-only named approval
decisions. A unique proposal decision prevents duplicate/conflicting decisions;
approval validates the current proposal hash/status and evidence references.
Changing a proposal creates a new version/hash and makes prior decision binding
invalid; this milestone does not mutate approved proposal contents. Approval
does not call an executor.

Define a strict future action request contract with enum allowlist, target
services constrained to the proposal, bounded typed parameters, explicit
preconditions/risk/rollback, approval ID, proposal hash, and idempotency key.
No execution interface is introduced.

## Evaluation and operational limits

Extend the existing offline evaluator to compare deterministic and configured
Ollama modes separately. No labels enter prompts/tools. Record model and prompt
versions, structured-output and grounding failures, latency, tokens, citation
validity, hypothesis ranking, proposal completeness/safety, and workflow
completion. If Ollama/model is unavailable, still emit deterministic results
and mark local-model evaluation unavailable; do not fabricate a model result.
Benchmark at least one user-installed small quantized Ollama model on demand;
record wall time and available Ollama memory/token metadata. This measures one
local workload only, not a general fit guarantee.

Do not add a new agent framework, vector DB, identity provider, or execution
system. Retain the existing DB workflow, retrieval service, FastAPI and local
Ollama daemon.
