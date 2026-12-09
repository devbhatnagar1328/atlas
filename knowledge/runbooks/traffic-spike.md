---
services: [checkout, payments, inventory]
incident_families: [traffic_spike]
tags: [request-rate, queue, capacity]
---
# Sudden request-volume increase

## Symptoms
- Request rate rises above the service's recent baseline.
- Queue depth or latency increases as capacity is approached.

## Diagnosis
1. Compare request rate, CPU, queue depth, latency, and errors for the same service and window.
2. Check whether the increase is also visible in dependent services or is localized to one endpoint.
3. Review recent deployments and traffic changes without assuming either caused the increase.
4. Distinguish higher legitimate demand from retries or a stalled downstream dependency.

## Mitigation guidance
- Follow the service owner's approved traffic shaping and capacity procedure.
- Check retry amplification and downstream capacity before increasing concurrency.
- Keep customer-impact decisions with the authorized service owner.

## Recovery
- Confirm request rate, queue depth, latency, and errors have stabilized.
- Check dependent services for delayed effects after traffic returns to normal.

## Escalation
- Contact the service owner when user-facing latency or errors are increasing.
- Contact the platform team if shared capacity or a common dependency is affected.
