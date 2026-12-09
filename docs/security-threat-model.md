# Security checklist and threat model

This is a local simulation and a documented engineering exercise, not a formal security audit, compliance assessment, or production deployment claim.

## Controls present

- Network ports in Compose and the API/worker metrics server bind to loopback. The API launcher defaults to `127.0.0.1`; no permissive CORS middleware is enabled.
- JSON inputs use typed Pydantic contracts, batch/body bounds and SQLAlchemy parameterized statements. No user-controlled SQL or file path is executed by the API.
- In development, event ingestion and investigation mutation endpoints can omit the bearer token only because the launcher is local-only. Set a long random `ATLAS_INVESTIGATION_API_TOKEN` to protect those routes. Production settings require that token for ingestion and workflow mutation, reject the default/common database credentials, and require configured named approvers. Approval, execution and closure routes always require a named Basic-authenticated identity and role.
- Approval binds to immutable proposal version/hash, action/targets/parameters, incident and investigation. Approver and executor must be different identities. Execution reaches only a fixed simulator allowlist; no arbitrary command, URL, SQL or production service control exists.
- LLM output is schema validated and its evidence IDs checked. Documents, telemetry and retrieved chunks are untrusted evidence, never system policy. The model receives no unrestricted tool handles and cannot approve, execute or mark an incident recovered.
- Logs do not include event bodies or prompts; broad driver exception text is removed from worker logs and dead-letter error summaries. Errors returned by health/readiness are bounded and safe.

## Threats and residual risks

| Surface | Threat | Mitigation and remaining limit |
|---|---|---|
| Local API | Unauthenticated ingestion/read endpoints abused by another local process | Loopback binding by default; protect host account. Put a trusted authenticated proxy in front before any shared-network exposure. Production mode requires investigation bearer token and named approvers, but ingress itself has no integrated user identity provider. |
| Basic credentials | Credential theft/replay on an exposed network | PBKDF2 verifiers, named roles, local TLS-free loopback only. Basic auth is not safe over an untrusted network; use TLS at a trusted proxy and a stronger identity provider before deployment. |
| Proposal/approval | Tampering, replay, self-approval, privilege misuse | Immutable hash/version binding, expiry/revocation, one-time approval consumption, distinct executor, idempotency key, allowlist and durable audit rows. Database administrator can alter local storage; audit is not cryptographically tamper-evident. |
| Prompt injection | Malicious runbook or telemetry instructions influence the model | Treat retrieved content as quoted evidence; prompts forbid policy/action changes; tools are narrow and outputs validated; regression tests cover injection strings. Model behavior is not a security boundary by itself. |
| LLM output | Hallucinated identifiers, unsafe action, false recovery | Validate schema and evidence references; supervisor fixes action parameters; human approval; simulator-only adapter; independent fresh telemetry verifier. LLM output is advisory. |
| Kafka/DLQ | Poison message, duplicate delivery, sensitive payload retention | Bounded retries, at-least-once delivery, inbox dedupe and bounded DLQ metadata. Original rejected bytes are retained in the DLQ; keep synthetic data here and restrict broker access. |
| Secrets/config | Accidental credential commit or insecure environment | No secrets belong in repository; `.env` ignored, no production DB default accepted. Use environment/secret manager supplied by deployment; don't print settings. Local Grafana fallback is explicitly development-only and loopback-bound. |
| Dependency/supply chain | Vulnerable package or compromised model artifact | `uv.lock`, checksum-validated ML artifacts, CI dependency install. A live vulnerability database scan was not available in this offline session; maintain dependency updates and run `uv audit`/a trusted scanner before release. |
| Resource exhaustion | Oversized bodies, agent fan-out, prompt, retry storms | Request/body, batch, task parallelism, generation and retry bounds; local resource caps. These are not a multi-tenant denial-of-service defense. |

## Release security checklist

- [ ] Keep all default Compose ports on loopback; never expose the development stack directly.
- [ ] Set unique DB/Grafana credentials, API bearer secret and PBKDF2 approvers; separate approver/executor accounts.
- [ ] Configure secret injection outside source control; scan repository and artifacts for credentials before publishing.
- [ ] Restrict PostgreSQL/Kafka/DLQ and Grafana/Tempo access; use TLS and identity-aware proxy before any shared host.
- [ ] Review telemetry, knowledge documents and DLQ data for sensitive information and define retention/backup policy.
- [ ] Review dependency advisories and model/artifact provenance.
- [ ] Confirm all action categories still route only to simulator adapter and recovery requires persisted telemetry.
- [ ] State clearly that local simulation is not production deployment or certification evidence.
