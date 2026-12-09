# Local deployment and resource-aware operation

## Supported local mode

Python processes run natively on macOS. Docker Compose runs PostgreSQL with pgvector and one Kafka KRaft broker. The core profile has only these two containers; API and worker are started as native processes. All published ports bind to `127.0.0.1`. Compose applies memory caps of 768 MiB to PostgreSQL and 1.5 GiB to Kafka (Kafka JVM heap: 768 MiB).

Copy `.env.example` to `.env`, replace both database-password placeholders with the same local value, and load it into each native-process shell with `set -a; source .env; set +a`. Compose reads `.env` automatically for its password interpolation. The sample values are placeholders for local development only.

```bash
uv sync --locked --extra dev
docker compose up -d --wait postgres kafka
bash scripts/init-topics.sh
uv run alembic upgrade head
```

In separate terminals:

```bash
uv run atlas-api
uv run atlas-worker
```

Run an event stream through the HTTP API and asynchronous pipeline:

```bash
uv run atlas-simulate --list
uv run atlas-submit-scenario deployment-regression-inventory \
  --api-url http://127.0.0.1:8000 --batch-size 100
curl -fsS http://127.0.0.1:8000/health/ready
curl -fsS http://127.0.0.1:8000/metrics
```

Use the API-backed investigation/approval endpoints and named approvers described in [demo.md](demo.md). `ATLAS_DATABASE_URL` and `ATLAS_KAFKA_BOOTSTRAP_SERVERS` override defaults. For the native macOS clients, use `127.0.0.1:5432` and `127.0.0.1:9092`. Inside Compose, Kafka advertises `kafka:19092`.

## Optional observability profile

This adds Prometheus, Grafana, Tempo and an OTLP collector. They have memory limits of 512, 384, 384 and 256 MiB, respectively, and add roughly 1.5 GiB of container limits before Docker overhead. The default local Grafana credential is development-only and must be overridden on a shared machine:

```bash
ATLAS_GRAFANA_PASSWORD='choose-a-local-password' \
  docker compose --profile observability up -d prometheus grafana tempo otel-collector
```

Set `ATLAS_OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318` in API/worker shells to emit traces. Scrapes target host-native ports via `host.docker.internal`. Grafana login is `admin` and the configured local password. Do not expose these services publicly.

## Resource-aware Apple M4, 16 GB

- Deterministic mode has no model download and is the standard demo/test path.
- Local LLM is optional; allow one active generation, at most three specialist tasks (configured lower on SQLite), bounded context/output, and a single Ollama generation semaphore.
- If memory pressure rises, stop the observability profile first, then stop Kafka/DB if doing offline model work. Do not run embeddings or reranking concurrently with generation by default.
- The `qwen2.5:3b-instruct-q4_K_M` setting is a candidate, not a fit/performance guarantee. Pull and measure manually. Small 1.5B–3B quantized candidates may be worth testing; 7B models are not guaranteed to be comfortable in 16 GB once macOS, Docker VM, KV cache and other containers are included.
- Check actual memory rather than relying on estimates: Activity Monitor or `ps -o rss= -p <pid>`, `docker stats --no-stream`, Ollama `ps`, and `vm_stat`. Record model quantization and context length with measurements. Do not leave expanded monitoring and Ollama loaded simultaneously unless actual free memory supports it.

## Stop and clean up

Stop native API/worker with Ctrl-C. Then:

```bash
docker compose --profile observability down
```

This preserves PostgreSQL, Kafka and observability volumes. To delete local data and traces intentionally:

```bash
docker compose --profile observability down -v
```

That command permanently removes all named Compose volumes.

## Configuration and startup dependencies

Database migrations must be applied before API/worker startup. API readiness requires PostgreSQL; the outbox allows event intake during Kafka/worker degradation. The worker requires PostgreSQL and Kafka and exits nonzero on startup failure. Ollama and trained ML artifacts are optional. FastEmbed model downloads are optional and only needed for local vector embedding; lexical retrieval remains available without them.

The API, event worker and long-running investigator worker expose loopback metrics/health on ports 8000, 8001 and 8002 respectively. `ATLAS_WORKER_METRICS_PORT` and `ATLAS_INVESTIGATOR_METRICS_PORT` can change the latter ports; update Prometheus scrape targets to match.
