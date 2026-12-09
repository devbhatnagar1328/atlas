# Security policy

ATLAS is a local simulation and is not certified or production hardened. Keep its services bound to loopback and do not connect the simulator executor to real infrastructure.

## Reporting a vulnerability

Do not post unpatched vulnerabilities in public issues. No project security contact is configured yet. Before inviting external contributions or publishing a public repository, the repository owner should enable GitHub private vulnerability reporting and provide a supported private reporting path. Until then, there is no established confidential reporting channel.

Please include affected versions, reproduction steps, impact, and any mitigation that can be shared safely. Avoid including real credentials or personal data.

## Local security notes

- `.env` is ignored by Git; `.env.example` contains placeholders only.
- Local Compose credentials are for loopback development and must be replaced before use on a shared machine.
- Human approval is enforced for simulated actions. The LLM has no unrestricted execution tools.
- Review [the threat model](docs/security-threat-model.md) and [local deployment guide](docs/deployment.md) before starting optional services.
