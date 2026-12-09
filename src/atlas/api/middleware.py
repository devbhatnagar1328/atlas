"""Small request-size guard and structured HTTP request logging."""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone
from uuid import uuid4
from opentelemetry import trace

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from atlas.metrics import api_metrics
from atlas.telemetry import context, propagate, tracer


logger = logging.getLogger("atlas.http")


class JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        fields = {
            "timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "component": record.name.split(".")[1] if "." in record.name else record.name,
            "message": record.getMessage(),
        }
        for key in ("request_id", "trace_id", "event_id", "service_id", "method", "path",
                    "operation", "status_code", "duration_ms", "incident_id",
                    "investigation_id", "proposal_id", "approval_id", "execution_id",
                    "verification_id", "task_id", "agent_name", "from_state", "to_state",
                    "actor", "tool_name", "provider", "error_type", "attempt", "will_retry",
                    "result_count", "tool_version"):
            if hasattr(record, key):
                fields[key] = getattr(record, key)
        span_context = trace.get_current_span().get_span_context()
        if span_context.is_valid and "trace_id" not in fields:
            fields["trace_id"] = f"{span_context.trace_id:032x}"
        return json.dumps(fields, separators=(",", ":"))


def configure_logging() -> None:
    root = logging.getLogger()
    if not any(getattr(handler, "_atlas_json_handler", False) for handler in root.handlers):
        handler = logging.StreamHandler()
        handler.setFormatter(JsonLogFormatter())
        handler._atlas_json_handler = True  # type: ignore[attr-defined]
        root.addHandler(handler)
    level_name = __import__("os").getenv("ATLAS_LOG_LEVEL", "INFO").upper()
    root.setLevel(getattr(logging, level_name, logging.INFO))


class RequestSizeAndLogMiddleware:
    """Buffer a bounded request body, reject oversize input, and log its outcome."""

    def __init__(self, app: ASGIApp, max_bytes: int) -> None:
        self.app = app
        self.max_bytes = max_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        request_id = str(uuid4())
        scope.setdefault("state", {})["request_id"] = request_id
        body = bytearray()
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            chunk = message.get("body", b"")
            if len(body) + len(chunk) > self.max_bytes:
                api_metrics.increment("atlas_rejected_events_total")
                api_metrics.increment("atlas_http_requests_total")
                response = b'{"detail":"request body exceeds configured size limit"}'
                logger.info(
                    "http_request",
                    extra={
                        "request_id": request_id,
                        "method": scope.get("method"),
                        "path": scope.get("path"),
                        "status_code": 413,
                        "duration_ms": 0.0,
                    },
                )
                await send(
                    {
                        "type": "http.response.start",
                        "status": 413,
                        "headers": [
                            (b"content-type", b"application/json"),
                            (b"x-request-id", request_id.encode("ascii")),
                        ],
                    }
                )
                await send({"type": "http.response.body", "body": response})
                return
            body.extend(chunk)
            if not message.get("more_body", False):
                break

        replayed = False

        async def replay_receive() -> Message:
            nonlocal replayed
            if not replayed:
                replayed = True
                return {"type": "http.request", "body": bytes(body), "more_body": False}
            return await receive()

        status_code = 500
        started = time.perf_counter()
        incoming = {key.decode("latin1"): value.decode("latin1")
            for key, value in scope.get("headers", [])
            if key.lower() in {b"traceparent", b"tracestate"}}
        token = context.attach(propagate.extract(incoming))
        trace_id = None

        async def log_send(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = int(message["status"])
                message["headers"] = [
                    *message.get("headers", []),
                    (b"x-request-id", request_id.encode("ascii")),
                ]
            await send(message)

        try:
            with tracer("atlas.api").start_as_current_span("http.request") as span:
                span_context = span.get_span_context()
                trace_id = f"{span_context.trace_id:032x}" if span_context.is_valid else None
                span.set_attribute("http.request.method", scope.get("method", ""))
                # Route template is assigned by FastAPI after dispatch; avoid raw query strings.
                span.set_attribute("url.path", scope.get("path", "")[:256])
                await self.app(scope, replay_receive, log_send)
                span.set_attribute("http.response.status_code", status_code)
        finally:
            duration = time.perf_counter() - started
            api_metrics.increment("atlas_http_requests_total")
            if status_code >= 500:
                api_metrics.increment("atlas_http_errors_total")
            api_metrics.observe("atlas_http_request_duration_seconds", duration)
            context.detach(token)
            logger.info(
                "http_request",
                extra={
                    "request_id": request_id,
                    "trace_id": _current_trace_id(),
                    "method": scope.get("method"),
                    "path": scope.get("path"),
                    "status_code": status_code,
                    "duration_ms": round(duration * 1000, 2),
                },
            )


def _current_trace_id() -> str | None:
    from opentelemetry import trace
    current = trace.get_current_span().get_span_context()
    return f"{current.trace_id:032x}" if current.is_valid else None
