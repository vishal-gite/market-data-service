# Security Policy

## Reporting a vulnerability
If you discover a security vulnerability in this repository, report it
privately rather than opening a public issue. Use your organization's
designated private security-disclosure channel (e.g., a private security
advisory on the repository, or a direct message to the maintainers) and
include:
- A description of the vulnerability and potential impact.
- Steps to reproduce.
- Any relevant logs/configuration (with secrets redacted).

Do not include real credentials, tokens, or production data in a report.

## Known, already-tracked security-relevant gaps
These are tracked, not hidden — see
[`docs/11-knowledge-base/KNOWN_ISSUES.md`](docs/11-knowledge-base/KNOWN_ISSUES.md)
for current detail and status:
- **KI-01**: the service-API-token filter rejects all protected requests if
  the token is unset at runtime, rather than failing fast at startup.
- **KI-03**: the S1 Actuator route family remains public under the existing deployment exposure controls. The retired Kite owner routes are no longer mapped.

## Secrets handling
- Never commit real credentials, API keys, or tokens to source control.
- The BSS consumer bearer, credentials for other providers, object-store credentials and the shared service API token must be
  supplied via untracked `.env` files or a production secret manager — see
  [`docs/09-operations/CONFIGURATION_REFERENCE.md`](docs/09-operations/CONFIGURATION_REFERENCE.md).
- BSS owns the Kite secret and token encryption key. [BSS secret settings](https://github.com/vishal-gite/broker-session-service/blob/main/docs/CONFIGURATION.md)

## Supported versions
This is an actively developed service; security fixes are applied to the
current `main` branch. No separate long-term-support branch policy exists
at this time.
