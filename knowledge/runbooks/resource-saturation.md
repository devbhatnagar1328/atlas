---
services: [checkout, database]
incident_families: [resource_saturation]
tags: [cpu, saturation, latency]
---
# Service resource saturation

## Symptoms
- CPU remains near its service limit across repeated samples.
- Latency or error rate increases during the same window.

## Diagnosis
1. Compare CPU, request rate, queue depth, latency, and errors using the same service and time window.
2. Check whether load increased first or CPU rose without a matching request-rate change.
3. Review deployment records and dependency health as separate possible causes.
4. Confirm the affected service's actual resource limit; the service catalog does not store runtime limits.

## Mitigation guidance
- Ask the service owner to follow its approved capacity or traffic-management procedure.
- Avoid increasing resource limits without checking host capacity and service constraints.
- If request volume is normal, investigate application or dependency behavior before attributing the issue to traffic.

## Recovery
- Confirm resource use and user-facing signals remain stable across several samples.
- Check that queues are draining and downstream services have not become saturated.

## Escalation
- Contact the service owner when high resource use is isolated to one workload.
- Contact the platform owner if shared infrastructure shows saturation.
