# Contributing to ATLAS

ATLAS is a local-first engineering project. Contributions should preserve the deterministic demo path, bounded agent tools, evidence provenance, human approval boundary, and simulator-only remediation.

## Development setup

1. Install Python 3.12+, `uv`, and Docker Compose.
2. Copy `.env.example` to `.env`, replace the two local password placeholders with the same value, then load it in each native-process terminal with `set -a; source .env; set +a`.
3. Run `uv sync --locked --extra dev`, `docker compose up -d --wait postgres kafka`, `bash scripts/init-topics.sh`, and `uv run alembic upgrade head`.
4. Follow [the end-to-end demo](docs/demo.md) for the complete local workflow.

The default Compose ports bind to loopback. The sample credentials are development-only; do not reuse them on a shared or exposed system. Ollama is optional.

## Checks before a pull request

```bash
uv run pytest -q
uv run python -m compileall -q src tests migrations
uv run alembic upgrade head --sql > /tmp/atlas-schema.sql
docker compose config --quiet
```

Live PostgreSQL/Kafka tests require disposable local services and are run separately by CI. Include tests for behavior changes, keep migrations forward-compatible, preserve benchmark caveats, and document new operational settings.

Pull requests should explain the user-visible or operational change, design trade-offs, validation performed, and any limitations. Do not include credentials, local databases, downloaded models, or generated cache files.

## Security reports

Do not disclose an unpatched vulnerability in a public issue. The repository owner should enable GitHub private vulnerability reporting before accepting public contributions. No separate security email is configured for this project.
