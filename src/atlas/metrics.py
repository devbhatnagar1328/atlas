"""Thread-safe, process-local Prometheus counters, gauges and histograms."""

from __future__ import annotations

from threading import Lock


class Metrics:
    # Fixed bucket sets bound storage and produce useful median/p95 estimates.
    DEFAULT_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)

    def __init__(self) -> None:
        self._lock = Lock()
        self._counters: dict[str, int] = {}
        self._gauges: dict[str, float] = {}
        self._observations: dict[str, tuple[int, float, list[int]]] = {}

    def increment(self, name: str, amount: int = 1) -> None:
        with self._lock:
            self._counters[name] = self._counters.get(name, 0) + amount

    def set_gauge(self, name: str, value: float) -> None:
        with self._lock:
            self._gauges[name] = value

    def observe(self, name: str, value: float) -> None:
        """Retain bounded count/sum aggregates for lightweight duration metrics."""
        with self._lock:
            count, total, buckets = self._observations.get(
                name, (0, 0., [0] * len(self.DEFAULT_BUCKETS))
            )
            observed = float(value)
            self._observations[name] = (count + 1, total + observed,
                [n + int(observed <= boundary) for n, boundary in zip(buckets, self.DEFAULT_BUCKETS)])

    def reset(self) -> None:
        with self._lock:
            self._counters.clear()
            self._gauges.clear()
            self._observations.clear()

    def render(self) -> str:
        with self._lock:
            counters = dict(self._counters)
            gauges = dict(self._gauges)
            observations = {name: (count, total, list(buckets))
                for name, (count, total, buckets) in self._observations.items()}
        lines = []
        for name, value in sorted(counters.items()):
            lines.extend((f"# TYPE {name} counter", f"{name} {value}"))
        for name, value in sorted(gauges.items()):
            lines.extend((f"# TYPE {name} gauge", f"{name} {value:g}"))
        for name, (count, total, buckets) in sorted(observations.items()):
            lines.append(f"# TYPE {name} histogram")
            for boundary, bucket_count in zip(self.DEFAULT_BUCKETS, buckets):
                lines.append(f'{name}_bucket{{le="{boundary:g}"}} {bucket_count}')
            lines.extend((f'{name}_bucket{{le="+Inf"}} {count}',
                f"{name}_sum {total:g}", f"{name}_count {count}"))
        return "\n".join(lines) + "\n"


api_metrics = Metrics()
worker_metrics = Metrics()
investigation_metrics = Metrics()
for _metric in ("atlas_llm_requests_total", "atlas_llm_timeouts_total",
        "atlas_llm_provider_failures_total", "atlas_llm_structured_output_failures_total",
        "atlas_llm_evidence_validation_failures_total", "atlas_approval_requests_total",
        "atlas_proposal_decisions_total", "atlas_approval_expired_proposals_total",
        "atlas_approval_conflicts_total", "atlas_unapproved_execution_attempts_total"):
    investigation_metrics.increment(_metric, 0)
