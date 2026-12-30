# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A TMF688 (v4) Event Management API on top of Apache Kafka, with webhook delivery through Kafka Connect HTTP sink connectors. Design rationale, API contract, risks and delivery semantics are in `docs/implementation-plan.md`; the user manual and specifications are the MkDocs site in `docs/` (`mkdocs.yml`; walkthrough in `docs/user-manual/`, `tmf688.*` table in `docs/specs/configuration.md`). `mkdocs build --strict` checks links; run it from a venv (`python3 -m venv .venv && source .venv/bin/activate && pip install -r docs/requirements.txt`).

Stack: Java 25, Spring Boot 4.1 (Spring Framework 7, Jackson 3, Spring Kafka 4), Kafka 4.1 (KRaft), Kafka Connect.

## Commands

The build needs JDK 25. The shell default may be older, so set it first:

```bash
export JAVA_HOME=/path/to/jdk-25                # with mise: $(mise where java)

mvn verify                                   # unit + Testcontainers ITs, needs Docker (or ./mvnw)
mvn verify -DskipITs                         # unit tests only
mvn -pl tmf688-connect-smt test              # one module

# one test class (or Class#method); -am builds required modules,
# the surefire flag stops modules without a match from failing
mvn -pl tmf688-adapter -am test -Dtest=EventQueryParserTest -Dsurefire.failIfNoSpecifiedTests=false

# full local stack: Kafka, Connect, adapter (:8080) with OIDC (Keycloak :8180) and PostgreSQL, echo listener,
# Kafbat UI (:8081), pgweb (:8082)
docker compose -f deploy/docker-compose.yml up -d --build
docker compose -f deploy/docker-compose.yml logs -f listener
deploy/smoke-test.sh                         # end-to-end test against the running stack

# opt-out overlays, combinable: no-auth (no Keycloak), kafka-storage (no PostgreSQL)
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.no-auth.yml up -d --build
AUTH=false deploy/smoke-test.sh
```

No linter or formatter is configured. `*Test` runs in surefire, `*IT` (Testcontainers, `adapter/it`) in failsafe: among them `DeliveryIT` (real Connect image, filter parity), `OidcIT` (real Keycloak) and `KafkaStorageIT` / `PostgresStorageIT` (same assertions on both storage types). Only the ITs boot the full context, so run them after adding beans.

## Architecture

Two modules:

- `tmf688-connect-smt`: one Connect predicate, `HeaderValueMatches`. It runs inside the Connect worker JVM, so it is compiled with `--release 17` and depends only on `connect-api` (`provided`). Do not use newer Java features or add runtime dependencies here.
- `tmf688-adapter`: stateless Spring Boot application (package `com.syalioune.tmf688.adapter`). All routes live under `/tmf-api/event/v4`, with `/tmf-api/eventManagement/v4` as an alias (`ApiPaths.BASE` / `LEGACY_BASE`: controllers, security matchers and the tenancy interceptor must list both).

Events are always in Kafka. Everything else goes through a store interface chosen by `tmf688.storage.type`: `TopicStore`, `HubStore`, `IdempotencyStore`. PostgreSQL implementations use plain `JdbcClient` (no DataSource auto-configuration, schema in `tmf688-postgres.sql`); there is no transaction with Connect, so `PostgresMaintenance` repairs hubs under row locks. Beans are selected with `@ConditionalOnKafkaStorage` / `@ConditionalOnPostgresStorage`. With the default `kafka` type there is no database and state lives in:

- **Hubs live in Kafka Connect.** A hub *is* a connector named `tmf688-hub-<uuid>`. Its TMF attributes are stored as extra `tmf688.hub.*` keys in the connector config (`HubConnectorKeys`), and `HubService` reads them back through the Connect REST API.
- **Topic metadata lives in a compacted Kafka topic.** `TopicRegistry` tails it on a virtual thread into an in-memory map. The tailing is done by `CompactedLog`, shared with the idempotency store. Startup blocks until it has caught up (it is a `SmartLifecycle` phased before the web server). Writes apply locally at once; other instances converge on their next poll.

### Filtering spans several files and both modules

`EventPublisher` copies the filterable attributes (`FilterField`) into `tmf.*` record headers. The same parsed `EventFilter` is then evaluated in two independent ways:

1. `GET /event`: `EventFilter.matches`, applied in `EventReader`.
2. Hub delivery: `AbstractHttpSinkConfigFactory.addFilterTransforms` renders one `Filter` SMT plus one `HeaderValueMatches` predicate per criterion (`=` gives `negate=true`, `!=` gives `negate=false`).

Both paths must keep the same semantics (OR within a criterion, AND across criteria, a missing header never matches, values trimmed). Filtering reads headers only, never the payload. Unknown query fields must stay a 400, so that a typo never subscribes a listener to everything.

The adapter has no compile dependency on the SMT module. The predicate is referenced by class name string (`HubConnectorKeys.HEADER_PREDICATE_CLASS`) and registered in `META-INF/services`, so a rename or config key change must be made on both sides by hand.

### Connector config

`HttpSinkConfigFactory` has two flavours selected by `tmf688.connect.flavour`: `aiven` (default) and `confluent`. Shared settings belong in `AbstractHttpSinkConfigFactory`; only HTTP sink specific keys go in the subclasses. In `build`, `tmf688.connect.extra-config` is merged after the generated settings (so it can override them), and the hub metadata keys are written last (so it cannot override those).

Workers need `connector.client.config.override.policy=All`, because each hub sets `consumer.override.auto.offset.reset=latest`.

## TMF688 conformance

The references are the TMF688B conformance profile and the TMF688 user guide (v4.0.0, published by TM Forum, not kept in the repository) and the Swagger file in `src/test/resources/conformance`. `AbstractConformanceIT` (run per storage type) checks them; its expectations come from those documents, so fix the code rather than the test, and record a deliberate deviation in `docs/conformance.md` with a `deviation...` test. `AttributeSelection` implements `?fields=` for every GET. Collection filtering (`AttributeFilter`) shares the grammar of `EventQueryParser`; hub queries stay header only.

API level hubs (`/hub`) use `topicId == null` in `HubService`, stored as an empty `tmf688.hub.topic.id`, with `TopicEntry.notifications` as source. `NotificationPublisher` writes topic notifications there, best effort.

## Multi-tenancy

Off by default (`tmf688.tenancy.*`). `TenancyWebConfiguration` resolves a `Tenant` per request and injects it into controller methods; services take it explicitly and must check `tenant.owns(...)` on everything they read (`Tenant.NONE` sees all; a resource without an owner belongs to the default tenant). Kafka topic names carry no tenant, so `TopicService.createKafkaTopic` and the retired registry entries (`deletedAt`) are what stop a tenant from reusing another's data. Hub connectors and DLQs are named with the tenant; older hubs are not.

### Idempotency

`Idempotency.execute` wraps each `POST`. The resource id is derived from key + body, and the stores keep only fingerprint and timestamp: replays are rebuilt from the retried request (`TopicService.created`, `EventPublisher.prepare`, `HubService.created`), so those must stay in step with the create paths. `docs/specs/openapi.json` is a committed copy that CI compares with the running adapter.

## Security and API docs

`SecurityConfiguration` holds two filter chains selected by `tmf688.security.enabled` (default off). Permissions are matched on method and path there, so a new endpoint needs a rule and a row in `AuthorizationRulesTest`. Web-slice tests must `@Import(SecurityConfiguration.class)`. The demo realm `deploy/keycloak/tmf688-realm.json` is shared by compose and `OidcIT`. OpenAPI comes from springdoc plus `OpenApiConfiguration`. Spec gaps are in `docs/conformance.md`.

## API collections

`collections/bruno` and `collections/postman` hold the same requests and assertions, maintained by hand: change both. CI runs them in every end-to-end variant (commands in `docs/user-manual/api-collections.md`).

## Web console

`tmf688.ui.enabled=true` (default off, on in compose) serves `resources/ui/` at `/ui/` (`ui/UiConfiguration`, `UiController`). Plain JS, no build step; it is a client of the public API only. The CSP forbids inline script and style, and server values go in as text (no `innerHTML`). `oidc.js` (sign-in with PKCE and token renewal, on when `tmf688.ui.oidc.client-id` is set) takes everything from the browser as arguments and is tested with `node --test tmf688-adapter/src/test/js/oidc.test.mjs` (Node 22.7+, not part of `mvn verify`). `app.js` has no tests: after changing it, try it in a browser against the compose stack.

## Monitoring

`deploy/monitoring/` has alert rules (`alerts.yml`, tested by `alerts-test.yml` with `promtool`) and two Grafana dashboards. They depend on metric names from the adapter (`TopicRegistryMetrics`, Micrometer) and from `deploy/connect/jmx-exporter.yml`, plus the three scrape job names in `prometheus.yml` / `prometheus-oidc.yml` (keep both in step). Delivery failures dead-letter and leave the task `RUNNING`.

## Conventions

- Jackson 3: imports are `tools.jackson.*`, not `com.fasterxml.jackson.databind`.
- Errors are thrown as `ApiException` and rendered in the TMF630 `Error` shape by `ApiExceptionHandler`. `ConnectClient` maps Connect failures to 502 (request rejected) or 503 (unavailable).
- Events are handled as raw JSON trees, not typed classes, so that unknown and extension attributes survive. `timeOcurred` is the TMF688 v4 spelling and is intentional.
- `CallbackValidator` is the SSRF guard for listener URLs. The compose file relaxes it (`allow-http`, private networks) for the demo only.
- The Dockerfiles copy module POMs and sources explicitly. Adding a Maven module means updating both `deploy/adapter/Dockerfile` and `deploy/connect/Dockerfile`.
