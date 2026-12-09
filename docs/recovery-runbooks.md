# Failure recovery runbooks

All procedures assume local synthetic data. Do not delete volumes until database and Kafka data are intentionally disposable. The system is at-least-once; inbox/idempotency handles duplicates, but no global exactly-once guarantee exists.

## PostgreSQL outage

1. Check `GET /health/ready` (503 means required DB unavailable) and `docker compose ps` / `docker compose logs postgres`.
2. Restore the database container/volume and confirm `pg_isready -U atlas -d atlas` before restarting worker.
3. API acceptance stops while DB is down. If an API response was lost after commit, resubmit the same event IDs/payloads; exact duplicates are safe.
4. Restart worker. Outbox rows that were not published remain pending or leased; expired leases return to claimable state. Inspect `/metrics` for backlog and blocked counts.

## Kafka outage

1. API can still accept events because event and outbox commit together. Check outbox backlog/blocked gauges and Kafka health.
2. Restart Kafka and verify topic configuration with `bash scripts/init-topics.sh` (the script is idempotent).
3. Restart or wait for worker publisher/client recovery; inspect relay failure counts. Retry limits eventually block a row in PostgreSQL; explicitly replay blocked rows using `uv run atlas-replay-outbox` after broker recovery.
4. Never delete the outbox row to clear an alert.

## Consumer restart or poisoned event

Consumer auto-commit is disabled. Processing/inbox transaction completes before offset commit. If the process dies after DB commit, restart redelivers the record and the inbox marks it duplicate before committing. If retries exhaust or validation is terminal, inspect the dead-letter topic and source offset. Preserve the original bytes, repair producer/schema issue, then use a controlled replay procedure; no automated arbitrary DLQ replay is provided.

## Worker restart and expired task lease

Investigation/execution tasks have bounded attempts, leases and fencing. Restart worker and run `uv run atlas-investigator work --limit 10` and `uv run atlas-investigator work-executions --limit 10`. Stale tasks are eligible for recovery after lease expiry. A fenced attempt cannot overwrite a newer lease holder. Inspect attempt/audit rows before manual retry.

## Ollama unavailable

`/health/ready` remains ready and reports local LLM optional unavailable. Deterministic provider mode is the supported fallback, but an explicitly selected Ollama investigation does not silently switch models. Check `uv run atlas-investigator provider-health`, restart Ollama, confirm the configured model is present, then explicitly retry an eligible investigation if desired.

## ML artifact unavailable

ML inference is advisory. A missing, incompatible, corrupt or unvalidated artifact yields unavailable/degraded prediction and never a default class. Confirm the artifact directory, metadata schema/version, checksum and `validated_for_inference` selection flag; retrain and evaluate before promoting. Incident detection and deterministic investigation continue.

## Retrieval degradation

Lexical PostgreSQL FTS remains usable if vector embedding is absent. A hybrid query reports degraded status when either leg fails. Check database/pgvector migration, document active-version state, local embedder model availability and retrieval metrics. Do not present an empty result as proof that no relevant guidance exists.

## Execution failed or uncertain

1. Do not repeat with a new idempotency key. Inspect `execution-status`/API execution record and durable simulator receipt.
2. A receipt plus uncertain DB outcome is reconciled by `uv run atlas-investigator reconcile-execution --execution-id <id> --username <executor>` only after review.
3. A failed/rejected attempt requires a new investigation/proposal/approval when state permits. The approving identity cannot execute its own proposal.

## Recovery verification inconclusive or timed out

An inconclusive result means required fresh unique consecutive samples were missing. Confirm data ingestion, service/metric identity, timestamps and freshness; collect new telemetry, then run verification again. A timeout is not recovery. `NOT_RECOVERED` or `PARTIALLY_RECOVERED` leaves the incident open for investigation. Only verifier `RECOVERED` can resolve it; closure is an additional audited action.
