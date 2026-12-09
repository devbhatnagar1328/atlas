"""Local OpenTelemetry tracing with optional OTLP/HTTP export.

Tracing is opt-in: without ``ATLAS_OTEL_EXPORTER_OTLP_ENDPOINT`` the SDK uses
its no-op provider and has no background thread or network dependency. Trace
context is propagated through Kafka headers when a trace is active.
"""

from __future__ import annotations

import logging
import os
import threading
import time
import urllib.error
import urllib.request
from functools import wraps
from contextlib import contextmanager
from typing import Iterator

from opentelemetry import context, propagate, trace
from opentelemetry.trace import Status, StatusCode
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter, SpanExportResult
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.proto.trace.v1.trace_pb2 import (
    ResourceSpans, ScopeSpans, Span, Status as OtlpStatus,
)
from opentelemetry.proto.common.v1.common_pb2 import AnyValue, InstrumentationScope, KeyValue

logger = logging.getLogger("atlas.telemetry")
_lock = threading.Lock()
_configured = False
_provider: TracerProvider | None = None


def _any_value(value) -> AnyValue:
    out = AnyValue()
    if isinstance(value, bool):
        out.bool_value = value
    elif isinstance(value, int):
        out.int_value = value
    elif isinstance(value, float):
        out.double_value = value
    elif isinstance(value, (tuple, list)):
        out.array_value.values.extend(_any_value(item) for item in value)
    elif value is None:
        out.string_value = ""
    else:
        out.string_value = str(value)[:512]
    return out


class LocalOtlpHttpExporter(SpanExporter):
    """Small OTLP protobuf exporter; avoids an exporter plugin dependency."""

    def __init__(self, endpoint: str, timeout_seconds: float = 2.0) -> None:
        self.endpoint = endpoint.rstrip("/")
        self.timeout_seconds = timeout_seconds

    def export(self, spans: tuple[ReadableSpan, ...]) -> SpanExportResult:
        request = ExportTraceServiceRequest()
        for item in spans:
            span_context = item.context
            if span_context is None:
                continue
            resource_spans = ResourceSpans()
            resource_spans.resource.attributes.extend(
                KeyValue(key=k, value=_any_value(v))
                for k, v in item.resource.attributes.items()
            )
            scope_spans = ScopeSpans()
            scope_spans.scope.name = item.instrumentation_scope.name
            scope_spans.scope.version = item.instrumentation_scope.version or ""
            span = Span(
                trace_id=span_context.trace_id.to_bytes(16, "big"),
                span_id=span_context.span_id.to_bytes(8, "big"),
                name=item.name,
                kind=int(item.kind),
                start_time_unix_nano=item.start_time or 0,
                end_time_unix_nano=item.end_time or item.start_time or 0,
                flags=int(span_context.trace_flags),
            )
            if item.parent is not None:
                span.parent_span_id = item.parent.span_id.to_bytes(8, "big")
            span.attributes.extend(
                KeyValue(key=k, value=_any_value(v)) for k, v in item.attributes.items()
            )
            if item.status:
                span.status.code = 2 if item.status.status_code.name == "ERROR" else 1
                span.status.message = item.status.description or ""
            scope_spans.spans.add().CopyFrom(span)
            resource_spans.scope_spans.add().CopyFrom(scope_spans)
            request.resource_spans.add().CopyFrom(resource_spans)
        try:
            body = request.SerializeToString()
            http_request = urllib.request.Request(
                self.endpoint + "/v1/traces", body,
                headers={"Content-Type": "application/x-protobuf"}, method="POST",
            )
            with urllib.request.urlopen(http_request, timeout=self.timeout_seconds) as response:
                if not 200 <= response.status < 300:
                    return SpanExportResult.FAILURE
            return SpanExportResult.SUCCESS
        except (OSError, urllib.error.URLError, ValueError):
            logger.warning("otel_export_failed", extra={"error_type": "export_unavailable"})
            return SpanExportResult.FAILURE

    def shutdown(self) -> None:
        return None

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        return True


def configure_tracing(service_name: str = "atlas") -> None:
    global _configured, _provider
    with _lock:
        if _configured:
            return
        endpoint = os.getenv("ATLAS_OTEL_EXPORTER_OTLP_ENDPOINT")
        if not endpoint:
            _configured = True
            return
        provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
        provider.add_span_processor(BatchSpanProcessor(LocalOtlpHttpExporter(endpoint)))
        trace.set_tracer_provider(provider)
        _provider = provider
        _configured = True


def shutdown_tracing() -> None:
    if _provider is not None:
        _provider.force_flush(timeout_millis=2000)
        _provider.shutdown()


def tracer(component: str):
    configure_tracing(component)
    return trace.get_tracer(component)


def traced(operation: str, component: str = "atlas"):
    """Add a service boundary span without coupling domain code to exporter setup."""
    def decorate(function):
        @wraps(function)
        def wrapped(*args, **kwargs):
            started = time.perf_counter()
            failed = False
            with tracer(component).start_as_current_span(operation) as span:
                try:
                    return function(*args, **kwargs)
                except Exception as exc:
                    failed = True
                    span.set_status(Status(StatusCode.ERROR))
                    span.set_attribute("error.type", type(exc).__name__)
                    raise
                finally:
                    from atlas.metrics import investigation_metrics, worker_metrics
                    metric_name = "atlas_" + operation.replace(".", "_") + "_duration_seconds"
                    duration = time.perf_counter() - started
                    worker_metrics.observe(metric_name, duration)
                    investigation_metrics.observe(metric_name, duration)
                    if failed:
                        failure_name = "atlas_" + operation.replace(".", "_") + "_failures_total"
                        worker_metrics.increment(failure_name)
                        investigation_metrics.increment(failure_name)
        return wrapped
    return decorate


def kafka_trace_headers() -> list[tuple[str, bytes]]:
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return [(key, value.encode("ascii")) for key, value in carrier.items()]


def current_trace_context() -> dict[str, str] | None:
    """Return only W3C propagation fields for persistence across async boundaries."""
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return carrier or None


@contextmanager
def attach_trace_context(carrier: dict[str, str] | None) -> Iterator[None]:
    token = context.attach(propagate.extract(carrier or {}))
    try:
        yield
    finally:
        context.detach(token)


@contextmanager
def kafka_consumer_context(headers) -> Iterator[None]:
    carrier = {}
    for key, value in headers or ():
        try:
            carrier[key] = value.decode("ascii") if isinstance(value, bytes) else str(value)
        except UnicodeDecodeError:
            continue
    token = context.attach(propagate.extract(carrier))
    try:
        yield
    finally:
        context.detach(token)

