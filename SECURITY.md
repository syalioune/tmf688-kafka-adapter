# Security policy

## Reporting a vulnerability

Do not open a public issue. Use GitHub's private vulnerability reporting
("Security" tab, then "Report a vulnerability"). Include the affected version, the impact and steps to reproduce.

## Supported versions

Before 1.0.0, only the latest release gets fixes.

## What the adapter does not protect against

Read this before exposing it. Details are in [docs/operations.md](docs/operations.md).

- **Authentication is off by default** in the adapter (the demo stack turns it on). When off, anyone who can reach
  the API can publish events, read recent events and make the Connect workers POST them to a URL of their choice.
  Enable OIDC (`tmf688.security.enabled=true`) or put the adapter behind a gateway.
- **The web console is opt-in** (`tmf688.ui.enabled`). Its files are public; it gets no more access than the token
  pasted into it.
- **Tenant isolation is opt-in and logical only.** Without multi-tenancy, permissions apply to all topics and hubs.
  With it, Kafka, Connect and the database are still shared.
- **The callback check is only a first line of defence.** DNS answers can change between validation and delivery,
  so restrict the egress of the Connect workers.
- **The Kafka Connect REST API must never be exposed.** It can create arbitrary connectors and read their configs.
- The compose files in `deploy/` are local demos: plain HTTP, fixed passwords and client secrets, relaxed callback
  checks.
