# Changelog

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

First public version.

### TMF688 conformance

- Base path `/tmf-api/event/v4`, with `/tmf-api/eventManagement/v4` as an alias.
- `POST`, `GET` and `DELETE /hub`: listeners of `TopicCreateEvent` and `TopicDeleteEvent`.
- `?fields=` on every `GET`; attribute filtering and `offset`/`limit` on collections. Unknown query parameters on
  `GET /topic` and hub lists are a 400.
- `@type`, `@baseType` and `@schemaLocation` are kept on topics and hubs.
- Publication rejects an incomplete `relatedParty`, `source`, `reportingSystem` or `analyticCharacteristic`.
- A hub without `query` takes the `headerQuery` of its topic. `headerQuery` must be a valid filter query.
- Demo stack with Keycloak and PostgreSQL, plus Kafbat UI and pgweb. Overrides leave out authentication or PostgreSQL.
- Conformance tests against the TMF688B profile, the user guide and the official Swagger file.

### Added

- Opt-in web console at `/ui/` (`tmf688.ui.enabled`) for topics, events and subscriptions.
- Console sign-in with the OIDC authorization code flow and PKCE, token renewal and sign-out (`tmf688.ui.oidc.*`).
- Optional `Idempotency-Key` header on topic creation, event publication and hub registration.
- Configurable storage of topics, hubs and idempotency records: Kafka (default) or PostgreSQL, with a hub repair loop.
- Documentation site (user manual, specifications) built with MkDocs and published to GitHub Pages.
- TMF688 v4 Topic, Event and Hub resources on Kafka, with webhook delivery through Kafka Connect.
- `HeaderValueMatches` Connect predicate for header-based hub filtering.
- `GET /topic/{id}/event/{eventId}` for recent events.
- Request size limit, cap on concurrent event reads, basic auth towards Kafka Connect.
- Prometheus metrics and a readiness check on the topic registry.
- Opt-in OpenID Connect protection with per-operation permissions.
- OpenAPI document and Swagger UI served at runtime.
- Testcontainers integration tests (Kafka, Connect, Keycloak), including delivery/retrieval filter parity.
- Grafana dashboards, tested Prometheus alert rules and a monitoring demo stack; topic registry gauges and request
  latency histograms; a `tmf688:metrics` permission for scrapers.
- Bruno and Postman collections, run by CI.
- End-to-end smoke test, CI workflow, operations guide.
- Opt-in multi-tenancy: tenant from a token claim, a header or a custom `TenantResolver`; isolated topics, events and
  hubs; per-tenant quotas, callback hosts and connector settings; tenant metric tag.

### Security

- Topic names that map to the registry or DLQ Kafka topics are rejected.
- Hub queries containing `${` are rejected, so Connect never expands them as config placeholders.
- Kafka Connect error bodies and dependency exception messages are not returned to clients.
- The callback check covers reserved address ranges and IPv4 addresses embedded in IPv6.

[Unreleased]: https://github.com/syalioune/tmf688-kafka-adapter/commits/main
