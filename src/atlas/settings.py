"""Environment-based settings shared by the API and worker processes."""

from __future__ import annotations

import os
import json
from urllib.parse import urlparse
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    environment: str = "development"
    database_url: str = "postgresql+psycopg://atlas:atlas@127.0.0.1:5432/atlas"
    kafka_bootstrap_servers: str = "127.0.0.1:9092"
    telemetry_topic: str = "telemetry.events"
    dead_letter_topic: str = "dead-letter.events"
    consumer_group: str = "atlas-event-ingestion"
    worker_metrics_port: int = 8001
    investigator_metrics_port: int = 8002
    outbox_batch_size: int = 25
    outbox_lease_seconds: int = 30
    outbox_max_attempts: int = 8
    consumer_max_attempts: int = 3
    batch_max_events: int = 100
    request_max_bytes: int = 1_048_576
    investigation_max_parallel_agents: int = 3
    investigation_task_timeout_seconds: int = 15
    investigation_deadline_seconds: int = 120
    investigation_max_attempts: int = 3
    investigation_retry_base_seconds: float = 0.5
    investigation_retry_max_seconds: float = 15.0
    investigation_api_token: str | None = None
    investigation_provider: str = "deterministic"
    ollama_base_url: str = "http://127.0.0.1:11434"
    ollama_model: str = "qwen2.5:3b-instruct-q4_K_M"
    ollama_timeout_seconds: int = 30
    ollama_context_tokens: int = 2048
    ollama_output_tokens: int = 384
    ollama_max_prompt_chars: int = 6000
    ollama_max_retries: int = 1
    local_approvers_json: str | None = None

    def __post_init__(self) -> None:
        if self.environment not in {"development", "test", "production"}:
            raise ValueError("environment must be development, test, or production")
        if not 1 <= self.batch_max_events <= 100:
            raise ValueError("batch_max_events must be between 1 and 100")
        if self.request_max_bytes < 1024:
            raise ValueError("request_max_bytes must be at least 1024")
        if self.outbox_batch_size < 1 or self.outbox_lease_seconds < 1:
            raise ValueError("outbox batch size and lease must be positive")
        if self.outbox_max_attempts < 1 or self.consumer_max_attempts < 1:
            raise ValueError("retry limits must be positive")
        if not 1 <= self.worker_metrics_port <= 65535:
            raise ValueError("worker_metrics_port must be a valid TCP port")
        if not 1 <= self.investigator_metrics_port <= 65535:
            raise ValueError("investigator_metrics_port must be a valid TCP port")
        if not 1 <= self.investigation_max_parallel_agents <= 3:
            raise ValueError("investigation concurrency must be between 1 and 3")
        if not 1 <= self.investigation_task_timeout_seconds <= 120:
            raise ValueError("investigation task timeout must be between 1 and 120 seconds")
        if not 5 <= self.investigation_deadline_seconds <= 600:
            raise ValueError("investigation deadline must be between 5 and 600 seconds")
        if not 1 <= self.investigation_max_attempts <= 5:
            raise ValueError("investigation max attempts must be between 1 and 5")
        if self.investigation_retry_base_seconds < 0 or self.investigation_retry_max_seconds < self.investigation_retry_base_seconds:
            raise ValueError("investigation retry backoff bounds are invalid")
        if self.investigation_api_token is not None and len(self.investigation_api_token) < 16:
            raise ValueError("investigation API token must be at least 16 characters")
        if self.environment == "production":
            database = urlparse(self.database_url)
            if (not database.scheme.startswith("postgresql") or
                    self.database_url == "postgresql+psycopg://atlas:atlas@127.0.0.1:5432/atlas" or
                    database.password in {"atlas", "password", "postgres", "changeme"}):
                raise ValueError("production requires an explicit non-default database URL")
            if not self.investigation_api_token:
                raise ValueError("production requires ATLAS_INVESTIGATION_API_TOKEN")
            if not self.local_approvers_json:
                raise ValueError("production requires configured named approvers")
        if self.investigation_provider not in {"deterministic", "ollama"}:
            raise ValueError("investigation provider must be deterministic or ollama")
        parsed_ollama = urlparse(self.ollama_base_url)
        if parsed_ollama.hostname not in {"127.0.0.1", "localhost", "::1"} or parsed_ollama.scheme not in {"http", "https"}:
            raise ValueError("Ollama URL must target a loopback host")
        if not 5 <= self.ollama_timeout_seconds <= 600:
            raise ValueError("Ollama timeout must be between 5 and 600 seconds")
        if not 512 <= self.ollama_context_tokens <= 8192:
            raise ValueError("Ollama context must be between 512 and 8192 tokens")
        if not 64 <= self.ollama_output_tokens <= 2048:
            raise ValueError("Ollama output must be between 64 and 2048 tokens")
        if not 1024 <= self.ollama_max_prompt_chars <= 64000:
            raise ValueError("Ollama prompt limit must be between 1024 and 64000 characters")
        if not 0 <= self.ollama_max_retries <= 2:
            raise ValueError("Ollama retries must be between 0 and 2")
        if self.local_approvers_json:
            try:
                approvers = json.loads(self.local_approvers_json)
                if not isinstance(approvers, dict) or not approvers:
                    raise ValueError
                for username, item in approvers.items():
                    if not username or not isinstance(item, dict) or item.get("role") not in {"approver", "admin", "viewer"}:
                        raise ValueError
                    salt = bytes.fromhex(item.get("salt", ""))
                    digest = bytes.fromhex(item.get("password_hash", ""))
                    if len(salt) < 16 or len(digest) != 32:
                        raise ValueError
            except Exception as exc:
                raise ValueError("local approvers must be JSON users with role, hex salt and PBKDF2 hash") from exc

    @classmethod
    def from_env(cls) -> Settings:
        defaults = cls()
        return cls(
            environment=os.getenv("ATLAS_ENVIRONMENT", defaults.environment).lower(),
            database_url=os.getenv("ATLAS_DATABASE_URL", defaults.database_url),
            kafka_bootstrap_servers=os.getenv(
                "ATLAS_KAFKA_BOOTSTRAP_SERVERS", defaults.kafka_bootstrap_servers
            ),
            telemetry_topic=os.getenv("ATLAS_TELEMETRY_TOPIC", defaults.telemetry_topic),
            dead_letter_topic=os.getenv("ATLAS_DEAD_LETTER_TOPIC", defaults.dead_letter_topic),
            consumer_group=os.getenv("ATLAS_CONSUMER_GROUP", defaults.consumer_group),
            worker_metrics_port=int(
                os.getenv("ATLAS_WORKER_METRICS_PORT", defaults.worker_metrics_port)
            ),
            investigator_metrics_port=int(os.getenv("ATLAS_INVESTIGATOR_METRICS_PORT",
                defaults.investigator_metrics_port)),
            outbox_batch_size=int(os.getenv("ATLAS_OUTBOX_BATCH_SIZE", defaults.outbox_batch_size)),
            outbox_lease_seconds=int(
                os.getenv("ATLAS_OUTBOX_LEASE_SECONDS", defaults.outbox_lease_seconds)
            ),
            outbox_max_attempts=int(
                os.getenv("ATLAS_OUTBOX_MAX_ATTEMPTS", defaults.outbox_max_attempts)
            ),
            consumer_max_attempts=int(
                os.getenv("ATLAS_CONSUMER_MAX_ATTEMPTS", defaults.consumer_max_attempts)
            ),
            batch_max_events=int(
                os.getenv("ATLAS_BATCH_MAX_EVENTS", defaults.batch_max_events)
            ),
            request_max_bytes=int(
                os.getenv("ATLAS_REQUEST_MAX_BYTES", defaults.request_max_bytes)
            ),
            investigation_max_parallel_agents=int(os.getenv("ATLAS_INVESTIGATION_MAX_PARALLEL_AGENTS",
                defaults.investigation_max_parallel_agents)),
            investigation_task_timeout_seconds=int(os.getenv("ATLAS_INVESTIGATION_TASK_TIMEOUT_SECONDS",
                defaults.investigation_task_timeout_seconds)),
            investigation_deadline_seconds=int(os.getenv("ATLAS_INVESTIGATION_DEADLINE_SECONDS",
                defaults.investigation_deadline_seconds)),
            investigation_max_attempts=int(os.getenv("ATLAS_INVESTIGATION_MAX_ATTEMPTS",
                defaults.investigation_max_attempts)),
            investigation_retry_base_seconds=float(os.getenv("ATLAS_INVESTIGATION_RETRY_BASE_SECONDS",
                defaults.investigation_retry_base_seconds)),
            investigation_retry_max_seconds=float(os.getenv("ATLAS_INVESTIGATION_RETRY_MAX_SECONDS",
                defaults.investigation_retry_max_seconds)),
            investigation_api_token=os.getenv("ATLAS_INVESTIGATION_API_TOKEN"),
            investigation_provider=os.getenv("ATLAS_INVESTIGATION_PROVIDER", defaults.investigation_provider),
            ollama_base_url=os.getenv("ATLAS_OLLAMA_BASE_URL", defaults.ollama_base_url),
            ollama_model=os.getenv("ATLAS_OLLAMA_MODEL", defaults.ollama_model),
            ollama_timeout_seconds=int(os.getenv("ATLAS_OLLAMA_TIMEOUT_SECONDS", defaults.ollama_timeout_seconds)),
            ollama_context_tokens=int(os.getenv("ATLAS_OLLAMA_CONTEXT_TOKENS", defaults.ollama_context_tokens)),
            ollama_output_tokens=int(os.getenv("ATLAS_OLLAMA_OUTPUT_TOKENS", defaults.ollama_output_tokens)),
            ollama_max_prompt_chars=int(os.getenv("ATLAS_OLLAMA_MAX_PROMPT_CHARS", defaults.ollama_max_prompt_chars)),
            ollama_max_retries=int(os.getenv("ATLAS_OLLAMA_MAX_RETRIES", defaults.ollama_max_retries)),
            local_approvers_json=os.getenv("ATLAS_LOCAL_APPROVERS_JSON"),
        )
