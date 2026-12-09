---
services: [inventory, checkout]
incident_families: [deployment_regression]
tags: [deployment, latency, errors]
---
# Deployment regression investigation

## Symptoms
- Latency or error rate changes after a deployment for the same service.
- A downstream caller may also show increased latency or errors.

## Diagnosis
1. Compare the first affected telemetry window with the deployment time and affected service.
2. Compare the deployed version and change summary with the previous known-good version.
3. Check whether the dependency graph points from an affected caller to the changed service.
4. Seek a second signal, such as error rate or availability, before treating a latency spike as a confirmed regression.

## Mitigation guidance
- Ask the service owner to use the team's approved rollback or traffic-shift procedure.
- Check compatibility and data-change notes before reverting a release.
- Keep the deployment record and the telemetry that motivated the decision linked to the incident.

## Recovery
- Compare latency and errors with the pre-change baseline over multiple samples.
- Verify that downstream services recover and that the deployed version or mitigation is recorded.

## Escalation
- Contact the service owner when symptoms are isolated to one service.
- Contact the dependency owner when the same symptom appears across dependent services.
