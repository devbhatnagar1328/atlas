---
services: [notifications]
incident_families: [queue_backlog_failure]
tags: [queue, backlog, asynchronous]
---
# Asynchronous queue backlog

## Symptoms
- Queue depth grows over multiple samples or remains above its normal range.
- Processing latency rises while synchronous checkout remains available.

## Diagnosis
1. Check queue depth, request rate, and processing latency over the same time range.
2. Compare enqueue and completion rates to determine whether work is arriving faster than it drains.
3. Review worker health and recent changes. A queue increase by itself does not identify the cause.
4. Check whether the backlog is isolated to one queue or shares a dependency with other services.

## Mitigation guidance
- Follow the queue owner's approved worker recovery and capacity procedures.
- Avoid unbounded concurrency increases; confirm downstream capacity and retry behavior first.
- Preserve queue messages unless the service owner confirms a safe discard or replay plan.

## Recovery
- Confirm the queue is draining and its depth is trending toward baseline.
- Confirm processing latency stabilizes and no dependent service is overloaded.

## Escalation
- Contact the messaging team if workers are healthy but completion rate remains low.
- Contact the dependency owner if workers cannot reach a required downstream service.
