# Testing and evaluation methodology

## Quality layers

- Domain contracts, simulator, topology and detector math are unit tested.
- SQLite-backed repository, API, workflow, retrieval, approval, action and verification tests cover deterministic behavior without Docker.
- Marked PostgreSQL migration and PostgreSQL/Kafka pipeline tests cover real integrations when `ATLAS_TEST_POSTGRES_URL` and `ATLAS_TEST_KAFKA_BOOTSTRAP_SERVERS` are set. CI starts both services and runs them; the present local sandbox could not.
- Offline migration DDL is generated through Alembic head in CI. Docker Compose configuration is validated separately.
- A true full-stack test needs a disposable database, broker/topic and local API/worker; it is not inferred from unit tests.

## Versioned experiment inputs

- Simulator scenarios carry scenario ID, scenario version, seed and expected labels. The five-case manifest hash is included in every unified report.
- ML data reports retain feature schema version, target, lookback/cadence, scenario grouping and seed; splits are by complete run group and temporal scenario data, not random rows. Selected artifacts include model version, training/evaluation metadata and SHA-256. `uv.lock` records package resolution.
- Retrieval benchmark config fixes corpus/runbook versions, chunker version, query set, filters, mode and `k`; documents/versions retain content hashes and source provenance.
- Prompt version and provider/model metadata are persisted for generation. Deterministic and local Ollama provider legs are identified separately. Model output schemas and evidence validation are evaluated independently.
- Each report records evaluator version, config, environment and manifest. Keep generated JSON as artifacts; do not overwrite the only prior results when benchmark definitions change.

## Metrics and interpretation

- **Detection:** precision, recall, false alerts/service-hour, simulated event-time delay, duplicate prevention, incident grouping/type and severity agreement. Precision is class-imbalance-sensitive and the simulator is a closed world.
- **Incident classification:** macro-F1 and per-class support; compare against majority/linear/tree baselines. Do not tune on the held-out scenario seeds.
- **Severity:** ordinal MAE and weighted underestimation cost. Underestimation is costlier than overestimation; report both and per-class results.
- **Failure risk:** Brier score, log loss, reliability/calibration curves and PR-AUC at a fixed 30-minute horizon. Censored labels are excluded. Avoid random-window leakage from the same scenario/run group.
- **Retrieval/reranking:** Recall@K, MRR, nDCG where graded judgments exist, no-answer behavior, citation validity and source freshness. Current retrieval evaluation is synthetic/runbook-grounded; no independent enterprise corpus exists.
- **LLM/agent:** JSON/schema validity, evidence-ID validity, grounded citation correctness, unsupported-claim rate, hypothesis top-1/top-3 rank, supporting/contradicting evidence coverage, proposal completeness/safety, workflow completion, timeouts, retries, tool-call count, tokens and duration. Automated overlap metrics do not establish semantic correctness.
- **End-to-end protocol:** event dedupe/replay, investigation completion, action allowlist, separation of duties, approval replay rejection, idempotency, execution reconciliation and verification outcome. False recovery is not estimable without a persistent-fault oracle independent of the adapter.
- **Reliability/performance:** completion under injected DB/Kafka/LLM failures, retry/DLQ behavior, recovery after restart, p50/p95 latency only with sample counts, throughput and process/container memory where measured.

## Comparison status

The current unified report provides deterministic detector results, the alert-rule root-cause baseline, deterministic multi-agent investigation and simulated remediation protocol. Its latest run covers 5 scenarios; deterministic multi-agent top-1/top-3 are both 1.0, citation validity 1.0, supporting evidence coverage 1.0, workflow completion 1.0 and mean local SQLite investigation latency 59.367 ms. These are synthetic protocol checks, not production-quality estimates.

The current evaluator explicitly records **ML-assisted comparison as not evaluated** because no trained prediction is joined into the benchmark investigation path, and **single-agent ablation as not implemented** because no isolated versioned single-agent configuration exists. Ollama was unavailable in the measured environment. These gaps stay visible instead of using mismatched metrics or fabricated numbers.

## Reproduce current reports

```bash
uv run atlas-investigator evaluate-unified --database-url sqlite:///:memory: \
  > docs/results/unified-evaluation-$(date +%F).json
uv run atlas-knowledge evaluate --lexical-only --output /tmp/atlas-retrieval-eval.json
uv run atlas-ml evaluate --output-dir /tmp/atlas-ml-eval
uv run python -m atlas.performance --scenario deployment-regression-inventory \
  --repetitions 3 --output /tmp/atlas-performance.json
```

The checked-in [unified result](results/unified-evaluation-2026-12-09.json) is a real run on the included scenario manifest. It records no Ollama availability, no ML-assisted comparison, no single-agent ablation and no estimable false-recovery rate.
