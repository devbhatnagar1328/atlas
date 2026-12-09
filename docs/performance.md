# Local performance evaluation

Run a repeatable three-trial deterministic local path:

```bash
uv run atlas-performance --scenario deployment-regression-inventory \
  --repetitions 3 --output docs/results/local-performance-$(date +%F).json
```

The probe generates 631 versioned simulator events per trial. It measures batch event submission using FastAPI `TestClient` and SQLite, serial detector processing per event, runbook indexing, five lexical retrieval queries, deterministic investigation, the simulator execution/verification protocol, and (when OS socket permissions allow) child API process launch to `/health/live`. It also records whole parent Python process peak RSS and the reported machine/runtime/model configuration.

## Recorded result

Measured on 2026-12-09, reported Apple M4, 8-core GPU, 16 GB unified memory, macOS 27.2.1 arm64, Python 3.12.10; deterministic provider, no local LLM. Across three trials:

| Measurement | Median | Observed range | Sample note |
|---|---:|---:|---|
| API batch event throughput | 2,914 events/s | 2,792–2,923 | 631 events / 7 in-process batches per trial; SQLite and TestClient only |
| Batch API latency | 32.7 ms | 32.2–32.9 ms | 7 batches/trial; p95 is omitted from summary due to small request sample |
| Detector/inbox processing per event | 0.856 ms | 0.840–0.870 ms | 631 event observations/trial, SQLite, no Kafka/network |
| Retrieval latency | 0.802 ms | 0.802–0.825 ms | 5 repeated lexical queries/trial; p95 is not statistically meaningful |
| Investigation workflow | 75.8 ms | 58.7–83.4 ms | deterministic SQLite, no embedding model or Ollama |
| Simulated execution | 13.6 ms | 13.2–15.2 ms | local action adapter, synthetic approval identity |
| Fresh-telemetry verification | 2.9 ms | 2.8–3.2 ms | generated simulator samples; not wall-clock production recovery |
| End-to-end local probe | 915 ms | 866–934 ms | includes local setup/index and deterministic protocol; no Kafka or human wait |
| Python process peak RSS | 113.2 MB | 107.9–114.9 MB | parent benchmark process, not each service or Docker VM |

Event-time detection delay was 30 seconds in all three deterministic runs. Native child-process startup measurement was unavailable because the execution sandbox denied loopback socket binding (`PermissionError`); the report records that status. No Kafka/PostgreSQL container memory, Ollama memory, LLM latency, or live service startup time was measured. These measurements are for repeatability/debugging on this workload only, not a capacity plan or production SLO.

Raw trials are in [local-performance-2026-12-09.json](results/local-performance-2026-12-09.json). The fastest available low-risk path is deterministic SQLite and lexical retrieval. The current synthetic workload does not justify another database, distributed workflow engine or model server.
