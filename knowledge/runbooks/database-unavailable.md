---
services: [database, checkout, inventory, payments, users]
incident_families: [dependency_failure]
tags: [database, availability, dependency]
---
# Shared database availability incident

## Symptoms
- Database availability falls or connection attempts fail across more than one dependent service.
- Errors and latency rise in checkout, inventory, payments, or user lookup at about the same time.

## Diagnosis
1. Compare database availability and error-rate summaries with the affected dependent services.
2. Check whether the services share a time window and environment; a single service-only symptom may have another cause.
3. Review recent database and network change records. Treat a recorded change as context, not proof of cause.
4. Check connection-pool saturation and database health using the approved read-only operational tools.

## Mitigation guidance
- Follow the database owner's service-specific recovery procedure before changing traffic or restarting processes.
- If a pool limit is suspected, compare active connections with configured limits and use the approved capacity playbook.
- Avoid repeated restart or retry loops; they can increase load while the dependency is unhealthy.

## Recovery
- Confirm database availability and error rate are stable across several samples.
- Confirm dependent services recover and that their queues or request latency return toward their own baselines.
- Record the timeline and evidence used to close the incident.

## Escalation
- Contact the platform database on-call when the database is unavailable or multiple dependent services remain degraded.
- Escalate to the affected service owners if dependency health is normal but application errors continue.
