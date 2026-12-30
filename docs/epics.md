# Epics and stories

## Product goal

Expose the TMF688 (v4) Event Management API on Apache Kafka. Producers publish events over REST, consumers read recent
events or subscribe a webhook, and Kafka Connect delivers matching events to it. The adapter is stateless. An optional
web console does the same from a browser.

**Not in scope:** filtering on the event payload, listener handshake, TMF688 v5, certification.

**Reference documents:** the TMF688B conformance profile v4.0.0, the TMF688 user guide v4.0.0
and the v4.0.0 Swagger definition. Where they disagree, the profile wins. Deviations are listed in
[Conformance](conformance.md).

## Users

| User | Needs |
|---|---|
| Producer | Publish events and know they are stored |
| Consumer and subscriber | Read recent events, receive matching ones on a webhook |
| Administrator | Manage topics |
| Operator and platform owner | Configure, secure, share and monitor the deployment |
| Developer | Build, run and verify the project |
| Console user | Do the above from a browser, mostly while trying out or troubleshooting |

## Reading this backlog

- Epics are listed in dependency order. Stories within an epic build on the earlier ones.
- Names, paths, defaults and status codes written `like this` are part of the public or operational contract.
- Design rationale is in [Architecture](implementation-plan.md). Details are in the [API reference](specs/api.md),
  [Configuration](specs/configuration.md), [Storage](specs/storage.md) and the user manual.

## Definition of done

- The acceptance criteria hold and are covered by automated tests.
- `./mvnw verify` passes.
- The documentation and the changelog reflect any change in behaviour.

## Global constraints

These apply to every story.

| Area | Constraint |
|---|---|
| Stack | Java 25, Spring Boot 4.1 (Spring Framework 7, Jackson 3, Spring Kafka 4), Apache Kafka 4.1 (KRaft), Kafka Connect distributed |
| Jackson | Imports are `tools.jackson.*`, not `com.fasterxml.jackson.databind` |
| Modules | `tmf688-connect-smt` (Connect plugin), `tmf688-adapter` (application, package `com.syalioune.tmf688.adapter`), `deploy/` |
| Base path | All API routes are under `/tmf-api/event/v4`, with `/tmf-api/eventManagement/v4` as an alias that behaves identically, security and tenancy included |
| Errors | TMF630 `Error` body (`code`, `reason`, `message`, `status` as string, `@type=Error`) for every failure |
| Events | Handled as raw JSON trees, never typed classes, so unknown and extension attributes survive |
| Spelling | `timeOcurred` is the TMF688 v4 spelling and is intentional |
| Secrets | Never return Connect error bodies or dependency exception messages to clients. Log only the host of a callback URL |
| Tests | `*Test` runs in surefire (no Docker), `*IT` runs in failsafe with Testcontainers |
| License | Apache-2.0 |

Two design rules apply across epics:

- State is reached through interfaces (`TopicStore`, `HubStore`, `IdempotencyStore`), with one implementation per
  storage type ([E6](#e6-postgresql-storage)).
- Services take a `Tenant` argument explicitly. Without multi-tenancy ([E9](#e9-multi-tenancy)) it is `Tenant.NONE`,
  which sees everything.

## Epic map

E1 to E16 are delivered. [Later candidates](#later-candidates) are not.

| Epic | Outcome | Depends on |
|---|---|---|
| [E1 Foundation](#e1-foundation) | Buildable skeleton with error handling | none |
| [E2 Topic management](#e2-topic-management) | Create, list, read and delete topics | E1 |
| [E3 Event publication](#e3-event-publication) | Events durably stored with filterable headers | E2 |
| [E4 Filtering and retrieval](#e4-filtering-and-retrieval) | Query grammar and recent event reads | E3 |
| [E5 Subscriptions and delivery](#e5-subscriptions-and-delivery) | Filtered webhook delivery through Connect | E4 |
| [E6 PostgreSQL storage](#e6-postgresql-storage) | Optional database for adapter state | E5 |
| [E7 Idempotent writes](#e7-idempotent-writes) | Safe client retries | E5, E6 |
| [E8 Security](#e8-security) | Opt-in OIDC protection and input hardening | E5 |
| [E9 Multi-tenancy](#e9-multi-tenancy) | Opt-in logical isolation | E6, E7, E8 |
| [E10 Observability](#e10-observability) | Metrics, probes, alerts, dashboards | E5 |
| [E11 Delivery pipeline](#e11-delivery-pipeline) | API document, end-to-end test, CI | E8, E10 |
| [E12 Documentation and open source](#e12-documentation-and-open-source) | Publishable project | all |
| [E13 Web console](#e13-web-console) | Opt-in browser client of the API | E5, E7, E8, E9, E11, E12 |
| [E14 TMF688 conformance](#e14-tmf688-conformance) | The profile is met and checked automatically | E5 to E11 |
| [E15 Console sign-in](#e15-console-sign-in) | Console users log in at their identity provider | E8, E13 |
| [E16 Console token renewal](#e16-console-token-renewal) | A console session outlives its access token | E15 |

---

## E1 Foundation

### S1.1 Multi-module build

As a developer, I want a two-module Maven build so that the Connect plugin and the application can evolve separately.

- Parent POM inherits `spring-boot-starter-parent` 4.1.x. The enforcer requires JDK 25+ and Maven 3.9+. A Maven
  wrapper is committed.
- `tmf688-connect-smt` compiles with `--release 17` and depends only on `connect-api` (`provided`).
- `tmf688-adapter` has no compile dependency on `tmf688-connect-smt`.
- Surefire and failsafe are configured so that `-DskipITs` skips only the integration tests.

### S1.2 Application skeleton and configuration

As an operator, I want typed configuration with safe defaults so that I can run the adapter with environment variables.

- Immutable `tmf688.*` configuration properties with the names and defaults of [Configuration](specs/configuration.md).
- Virtual threads and graceful shutdown are on.
- Producer: `acks=all`, `enable.idempotence=true`, bounded `max.block.ms` and `delivery.timeout.ms`, shorter than the
  publish timeout (`10s`). Consumers never auto commit.
- Actuator exposes `health`, `info` and `prometheus`, with liveness and readiness probes.
- Every `href` is built from `tmf688.api.public-base-url`.

### S1.3 Error handling

As an API client, I want one error format so that I can handle failures uniformly.

- Services throw a single `ApiException` type carrying status, code, reason and message.
- One exception handler renders it, and also standard MVC failures (404, 405, 415, validation) with their own status.
- Validation and malformed JSON give 400 with code `INVALID_REQUEST`.
- Unexpected errors give 500 `INTERNAL_ERROR` with no internal detail.
- A body larger than `api.max-request-size` (`1MB`) gives 413, whether the length is declared or chunked.

---

## E2 Topic management

### S2.1 Compacted topic as a key/value store

As the adapter, I want to keep metadata in Kafka so that no database is needed.

- A reusable component creates the compacted topic (one partition) and tails it from the beginning on a virtual thread,
  with no consumer group and no committed offsets.
- Startup blocks until the reader has reached the end offsets seen at start, and fails after
  `registry-load-timeout` (`30s`). It completes before the web server accepts traffic.
- Writes are synchronous and applied to memory at once (read-your-writes). Other instances converge on their next poll.
- A failed reader marks itself unhealthy and restarts from its last offset. A null value is a tombstone.

### S2.2 Create a topic

As an administrator, I want `POST /topic` so that producers have a destination.

- Body: `name` (mandatory, at most 180 characters, `[A-Za-z0-9._\- ]+`), `contentQuery`, `headerQuery`, `@type`,
  `@baseType`, `@schemaLocation` (stored and returned; `@type` defaults to `Topic`).
- `headerQuery` (at most 2048 characters) must be a valid S4.1 query, else 400: it is the default of hubs (S5.6).
  `contentQuery` is free text.
- Creates Kafka topic `tmf688.<slug>`, where the slug is the lower-cased name with other character runs replaced by `-`
  and outer `-` removed. Partitions and replication factor come from configuration.
- Metadata (UUID, name, queries, Kafka topic, creation time, tenant, deletion time) goes to `tmf688.registry.topic`.
- 201 with `id`, `href`, `name`, queries, `@type=Topic`, and a `Location` header.
- 409 if the name exists or another topic already maps to the same Kafka topic.
- 400 if the slug maps to the registry topic, the idempotency topic or the dead letter prefix.
- Kafka unavailable gives 503.
- Name uniqueness holds within one instance with Kafka storage.

### S2.3 List and read topics

- `GET /topic` supports attribute filtering (S14.3), `offset` (`>= 0`) and `limit` (default 100, 1 to 1000), ordered
  by creation time, with `X-Total-Count` and `X-Result-Count`.
- `GET /topic/{id}` gives 200 or 404.

### S2.4 Delete a topic

- `DELETE /topic/{id}` gives 204, or 404.
- The Kafka topic and its events are kept unless `topics.delete-kafka-topic=true`. The Kafka topic is then deleted
  first; if that fails, 503 and the topic stays listed so that the request can be repeated.
- Once [E5](#e5-subscriptions-and-delivery) exists, a topic with hubs gives 409.

---

## E3 Event publication

### S3.1 Publish an event

As a producer, I want `POST /topic/{topicId}/event` so that my event is stored once I get a 201.

- The body is a JSON object with `eventType` and `event` (an object). Otherwise 400. Unknown topic gives 404.
- Attributes that are mandatory when their parent is present are checked (S14.4).
- The server fills missing values: `id` (from `eventId`, else a UUID), `eventId` (= `id`), `eventTime` (UTC, ISO-8601,
  millisecond precision), `timeOcurred` (from `timeOccurred`, else `eventTime`), `@type=Event`. `href` is always
  overwritten, with the id encoded as a path segment. Client values are otherwise kept.
- Record key: `correlationId`, else `eventId`. Record value: the full event JSON.
- The send is synchronous. 413 if Kafka rejects the size, 503 on any other failure or timeout.
- Preparing (validate and enrich) is separate from sending, and deterministic for a given id and time. E7 relies on it.

### S3.2 Record headers

As a filter, I want attributes in headers so that I never parse the payload.

- `tmf.eventType`, `tmf.domain`, `tmf.priority`, `tmf.correlationId`, `tmf.title` when the attribute is a non-blank
  scalar (trimmed), plus `tmf.id` and `tmf.eventId`.
- CloudEvents binary mode: `ce_specversion=1.0`, `ce_id`, `ce_type`, `ce_source` (`urn:tmf688:adapter`), `ce_time`,
  and `content-type=application/json`.

---

## E4 Filtering and retrieval

### S4.1 Query grammar

As a subscriber, I want a basic filter language so that I only receive what I need.

```
query     := criterion ( '&' criterion )*
criterion := field ( '=' | '!=' ) value ( ',' value )*
field     := eventType | domain | priority | correlationId | title
```

- Values within a criterion are OR'ed, criteria are AND'ed. Values are trimmed.
- A missing header never matches: `=` drops the event, `!=` keeps it.
- Empty or absent query matches everything.
- Unknown field, malformed criterion or empty value list gives 400. A typo must never subscribe to everything.
- One parser serves both the hub body (not URL-decoded) and the request query string (URL-decoded, with reserved
  parameters `limit`, `offset`, `fields`, `sort` skipped).
- A hub query containing `${` is rejected, so Connect never expands it as a config placeholder.

### S4.2 List recent events

As a consumer, I want `GET /topic/{topicId}/event` to inspect what was published.

- Reads at most `retrieve-scan-depth` (`2000`) records per partition from the end, with a group-less consumer, up to
  the end offsets seen at the start and within `retrieve-timeout` (`5s`, partial result after that).
- Filters on headers with S4.1, returns newest first with `X-Result-Count`. Non-JSON records are skipped.
- `limit` defaults to 50, from 1 to 500, `offset` to 0, else 400.
- First level attributes without a header can also be filtered here, on the stored JSON (S14.3).
- More than `max-concurrent-reads` (`8`) simultaneous reads gives 503.

### S4.3 Get a recent event

- `GET /topic/{topicId}/event/{eventId}` finds it by the `tmf.id` header within the same scanned tail, else 404.

---

## E5 Subscriptions and delivery

### S5.1 Header predicate

As a Connect worker, I need a predicate on string headers so that the built-in `Filter` SMT can drop events.

- Class `com.syalioune.tmf688.connect.HeaderValueMatches`, registered in `META-INF/services`.
- Config: `header.name` (required), `values` (required list, at least one non-blank), `ignore.case` (default `false`).
- True when the last header of that name, trimmed, is one of the values. Missing or null header gives false.
- Java 17 and no runtime dependency beyond `connect-api`. The record value is never read.

### S5.2 Local stack

As a developer, I want one command that starts everything so that delivery can be verified.

- `deploy/docker-compose.yml` starts, with ports bound to `127.0.0.1` only:
  - Kafka (KRaft) and Connect
  - the adapter (`:8080`), with OIDC and PostgreSQL storage
  - Keycloak (`:8180`) and PostgreSQL
  - an HTTP echo service named `listener`
  - Kafbat UI (`:8081`) to browse topics, messages, consumer groups and connectors, and pgweb (`:8082`)
- Overrides turn each of these off: `docker-compose.no-auth.yml` and `docker-compose.kafka-storage.yml`.
- The Connect image contains the Aiven HTTP sink (download pinned by version and SHA-256) and the predicate jar, with
  `connector.client.config.override.policy=All` and string converters.
- Dockerfiles copy module POMs and sources explicitly. The adapter runs as a non-root user.
- The compose file relaxes the callback checks (`allow-http`, private networks) for the demo only.

### S5.3 Connect REST client

- Create or replace (`PUT /connectors/{name}/config`), read config, delete, read state, list all with `?expand=info`.
- State is `FAILED` if any task failed, else the connector state.
- Mapping: 404 means absent, 409 (rebalance) gives 503, other 4xx gives 502 (body logged, never returned), 5xx and
  I/O errors give 503.
- Connect and read timeouts, optional basic auth.

### S5.4 Connector configuration

As the adapter, I want to render one HTTP sink connector per hub so that each subscriber is isolated.

- A factory interface with two flavours selected by `connect.flavour`: `aiven` (default) and `confluent` (requires
  `connect.worker-bootstrap-servers`). Shared settings live in a common base class.
- Shared: `topics`, `tasks.max`, string key, value and header converters,
  `consumer.override.auto.offset.reset=latest`, `errors.tolerance=all`, dead letter topic `tmf688.dlq.<hubId>` with
  context headers, error messages not logged.
- Filters: criterion `i` gives transform `tmf688f<i>` (`org.apache.kafka.connect.transforms.Filter`) with predicate
  `tmf688p<i>`. `=` renders `negate=true`, `!=` renders `negate=false`. Values are sorted. Match-all renders none.
- Aiven: `http.url`, JSON content type, `batching.enabled=false`, `http.authorization.type=none`, retries and backoff.
- Confluent: `http.api.url`, `POST`, one record per request, `behavior.on.error=log`, error and result reporter topics
  derived from the dead letter name.
- Merge order: generated settings, then `connect.extra-config` (may override), then the metadata keys
  `tmf688.hub.id`, `tmf688.hub.topic.id`, `tmf688.hub.callback`, `tmf688.hub.query` (never overridable).

### S5.5 Callback validation

As an operator, I want callbacks checked so that subscribers cannot target internal services.

- `https` only unless `callback.allow-http`. Embedded credentials, missing host and invalid URI are rejected with 400.
- Optional `callback.allowed-hosts` (exact or `*.domain`).
- With `block-private-networks` (default), every resolved address must be public. Reject loopback, any-local,
  link-local, site-local, multicast, `fc00::/7`, `0.0.0.0/8`, `100.64.0.0/10`, `192.0.0.0/24`, `198.18.0.0/15`,
  `240.0.0.0/4`, and such addresses embedded in 6to4 or NAT64 IPv6.
- Unresolvable host gives 400. The resolver is injectable for tests.

### S5.6 Hub API

As a subscriber, I want to register, list, read and remove listeners on a topic.

- A hub without `query` (absent or blank) takes the topic's `headerQuery`, copied into the hub and returned as its
  `query`. A hub query replaces it entirely. `contentQuery` is the intended default for the payload but is not applied,
  as payload filtering is not supported. API level hubs have no default.
- With Kafka storage, **a hub is a connector** named `tmf688-hub-<uuid>`. No other state exists.
- `POST /topic/{topicId}/hub` with `callback` (mandatory) and `query`, both at most 2048 characters: validate topic,
  query and callback, then create. 201 with `id`, `href`, `callback`, `query`, `@type=Hub`. `@type`, `@baseType` and
  `@schemaLocation` are stored and returned; `${` in them is rejected.
- `GET /topic/{topicId}/hub` lists the hubs of that topic. `GET .../hub/{hubId}` adds the extension field `status`
  (`UNKNOWN` if Connect has none). `DELETE` gives 204.
- Non-UUID id, unknown hub or hub of another topic gives 404.
- Completes S2.4: a topic with hubs cannot be deleted.

### S5.7 Delivery verification

- Integration test with a real Connect image: for a set of queries, the events delivered to a hub are exactly those
  returned by `GET /event` with the same query, including `!=` and missing attributes.
- Delivery is at-least-once. With `tasks.max=1`, order per key is kept. Retry exhaustion dead-letters the record and
  the task stays `RUNNING`.

---

## E6 PostgreSQL storage

### S6.1 Storage selection

- `tmf688.storage.type=kafka|postgres` selects beans through two conditional annotations. Events stay in Kafka.
- No DataSource auto-configuration: with `kafka` no database is needed. With `postgres`, build a HikariCP pool and use
  plain `JdbcClient`. A missing URL fails startup.
- `tmf688-postgres.sql` is idempotent and applied at startup under an advisory lock, unless
  `initialize-schema=false`. Tables: `tmf688_topic`, `tmf688_hub`, `tmf688_idempotency`.
- Database failures give 503 and fail readiness.

### S6.2 Topic store

- Same behaviour as the Kafka store. A partial unique index on `kafka_topic` for live rows makes names unique across
  instances, and the violation becomes a 409.

### S6.3 Hub store and repair loop

As an operator, I want hubs and connectors to converge although no transaction spans both.

- States `PENDING`, `ACTIVE`, `DELETING`, `FAILED`. The API shows only `ACTIVE` and `DELETING`.
- Create: insert `PENDING`, put the connector, then `ACTIVE`. On failure mark `FAILED` and clean up (best effort).
  Repeating a create that already succeeded is a no-op.
- Delete: mark `DELETING`, delete the connector, delete the row.
- Every `reconcile-interval` (`30s`), under `FOR UPDATE SKIP LOCKED` so that any number of instances may run: expire
  `PENDING` rows older than `pending-timeout`, finish `FAILED` and `DELETING`, recreate missing connectors of `ACTIVE`
  hubs from current configuration after validating the callback again, and drop expired idempotency rows.
- Connectors without a row are left alone. Connector settings and credentials are never stored.

### S6.4 Storage parity

- `KafkaStorageIT` and `PostgresStorageIT` run the same assertions: resource lifecycle, and state surviving a restart.
- A test proves that a connector removed behind the adapter's back is recreated.
- The compose stack runs on PostgreSQL. The override `docker-compose.kafka-storage.yml` runs it on Kafka storage.

---

## E7 Idempotent writes

### S7.1 Idempotency-Key semantics

As a client, I want to retry a `POST` safely after a timeout or a 503.

- Optional header on `POST /topic`, `POST .../event` and `POST .../hub`. 1 to 255 visible ASCII characters, else 400.
- Key scope: tenant, caller, operation including topic id, key (hashed with SHA-256).
- Fingerprint: SHA-256 of the body with object properties sorted.
- The resource id is a name-based UUID derived from scope and fingerprint, so a half finished write targets the same
  resource on retry.
- Results: replay gives the original 201 with `Idempotency-Replayed: true`; a different body gives 422
  `IDEMPOTENCY_KEY_REUSED`; a still running request gives 409 `IDEMPOTENCY_IN_PROGRESS`.
- A failed request releases its key. If recording success fails, still answer success.
- Stores keep only fingerprint and timestamp, never request or response content. Replays are rebuilt from the retried
  request, so they must stay in step with the create paths.
- A topic or hub that already exists with the derived id is returned or re-put, not duplicated, and does not count
  twice against a quota.
- `idempotency.enabled=false` ignores the header.

### S7.2 Kafka store

- Completed keys in `tmf688.registry.idempotency` (`compact,delete`, retention = `ttl` `24h`), loaded like S2.1.
- Running keys are local to the instance and expire after `claim-timeout` (`2m`). At most `max-entries` (100 000)
  completed keys are held, oldest evicted first.

### S7.3 PostgreSQL store

- One upsert statement claims a new or expired key, so exactly one of two concurrent requests runs on any instance.

---

## E8 Security

### S8.1 OIDC resource server

As an operator, I want opt-in token protection (`tmf688.security.enabled`, default `false`).

- Exactly one of two filter chains is active: open (with a startup warning) or JWT. Both are stateless, without CSRF.
- Permissions by method and path, from claim `authorities-claim` (`scope`; list or space separated string; dotted
  path for nested claims):

| Operation | Permission |
|---|---|
| `GET`, `HEAD` topics and events | `tmf688:read` |
| `POST` events | `tmf688:publish` |
| Everything under `/hub` (API level and per topic), reads included | `tmf688:subscribe` |
| `POST`, `DELETE` topics | `tmf688:admin` |
| Non-public actuator endpoints | `tmf688:metrics` |

- Health, info and API documentation paths are public. Any other request needs authentication.
- Validate issuer, optional audience (warn when unset) and `RS256`. `issuer-uri` is required. Keys are fetched on first
  use, so the adapter starts while the provider is down.
- 401 and 403 keep the `WWW-Authenticate` header and add the TMF630 body.
- Tests: one row per endpoint in an authorization rules test.

### S8.2 Keycloak demo

- `docker-compose.yml` imports `deploy/keycloak/tmf688-realm.json` with clients `tmf688-admin` (all permissions),
  `tmf688-reader` (read) and `tmf688-metrics` (scrape).
- `OidcIT` uses the same realm file against a real Keycloak.

---

## E9 Multi-tenancy

### S9.1 Tenant resolution

As a platform owner, I want tenants to share the deployment without seeing each other (`tenancy.enabled`, default off).

- Strategies `claim` (default, claim `tenant`, requires security) and `header` (`X-Tenant-Id`, trusted gateway only).
  A user-provided `TenantResolver` bean replaces both.
- Tenant ids match `[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?`. Configured ids are checked at startup.
- No tenant, invalid tenant, or unknown tenant with `require-known` gives 403.
- The tenant is resolved by an interceptor and injected into controller methods. It fails closed.

### S9.2 Isolation

- Every resource read is checked for ownership. Another tenant's resource gives 404.
- A resource without an owner belongs to `default-tenant`.
- Kafka topic names carry no tenant, so names are global: a second tenant gets 409 without learning anything else.
- Reuse of an existing Kafka topic is allowed only to its previous owner: create atomically on the broker, and keep a
  retired registry entry (`deletedAt`, owner) when a deleted topic's data is kept. Unowned data goes to the default
  tenant.
- Hub connectors are named `tmf688-hub-<tenant>-<hubId>`, dead letter topics `tmf688.dlq.<tenant>.<hubId>`, and the
  config holds `tmf688.hub.tenant`. The default tenant can still read and delete hubs created before tenancy.

### S9.3 Per-tenant limits and settings

- `max-topics` and `max-hubs` (global defaults and per tenant, 0 = unlimited). Exceeding gives 403 `QUOTA_EXCEEDED`.
  Quotas hold per instance; hub creation is locked per tenant.
- Per-tenant `allowed-hosts` further restricts callbacks. Per-tenant `extra-config` is merged over the global one.

### S9.4 Tenant observability

- `http.server.requests` gets a `tenant` tag, and gauge `tmf688.tenant.topics` counts topics. Only the default and
  configured tenants are named; others are `other`, so time series stay bounded.
- Integration tests cover isolation with both storage types.

---

## E10 Observability

### S10.1 Health and metrics

- Readiness includes a `topicRegistry` indicator for whichever store is active.
- Gauges `tmf688.topic.registry.healthy` and `tmf688.topics`. HTTP latency histograms are on.
- The Connect image ships the Prometheus JMX exporter (pinned and checksummed), inactive unless enabled through
  `KAFKA_OPTS`, with rules in `deploy/connect/jmx-exporter.yml`.

### S10.2 Alerts and dashboards

- `deploy/monitoring/` holds Prometheus config for jobs `tmf688-adapter`, `tmf688-connect` and
  `tmf688-kafka-exporter` (plus an OIDC variant kept in step), `alerts.yml`, `promtool` tests in `alerts-test.yml`, and
  two Grafana dashboards (adapter; hubs and delivery).
- Alerts: the names and actions listed in [Operations](operations.md#monitoring), plus a recording rule
  `tmf688:hub_consumer_lag:sum` that ignores groups without a connector.
- Compose overrides start Prometheus, Grafana and the lag exporter, with and without OIDC.

---

## E11 Delivery pipeline

### S11.1 OpenAPI document

- springdoc serves `/v3/api-docs` and `/swagger-ui.html` for `/tmf-api/**`, can be disabled, and declares bearer auth
  when security is on. Event bodies are free-form objects.
- A copy is committed at `docs/specs/openapi.json`.

### S11.2 End-to-end smoke test

`deploy/smoke-test.sh` (bash, curl, jq) runs against the compose stack and checks: readiness; unless `AUTH=false`, 401, 403
and reader access; webhook delivery and filtering; `GET /event` and by id; metrics, API document and web console; idempotent replay
and 422; 409 on deleting a topic with a hub; cleanup.

### S11.3 Continuous integration

- Build job: `./mvnw -B verify`.
- Monitoring job: `promtool` config check and rule tests, dashboard JSON validation.
- End-to-end matrix: Kafka, Kafka with OIDC, PostgreSQL. The Kafka run fails if the served OpenAPI document differs
  from the committed copy.
- Read-only token permissions. Dependabot is configured.

---

## E12 Documentation and open source

### S12.1 Documentation site

- MkDocs Material site in `docs/`: home, user manual (getting started, web console, topics and events, subscriptions, idempotency,
  authentication, multi-tenancy), specifications (API, storage, configuration, conformance), operations, architecture.
- `mkdocs build --strict` passes. A workflow publishes to GitHub Pages from `main`.

### S12.2 Operations and conformance

- Operations guide: security hardening, sizing, monitoring, upgrades and known limits.
- Conformance page that states plainly that the project is not certified, and lists the gaps.

### S12.3 Project files

- README, LICENSE, NOTICE, CONTRIBUTING, CODE_OF_CONDUCT, SECURITY, CHANGELOG (Keep a Changelog), issue and pull
  request templates, and `CLAUDE.md`.

---

## E13 Web console

### S13.1 Serving the console

As an operator, I want an opt-in console served by the adapter so that there is nothing else to deploy.

- `tmf688.ui.enabled` (`TMF688_UI_ENABLED`), default `false`. Disabled, `/ui` and everything under it is not served
  (404, or 401 with security on).
- Plain HTML, CSS and JavaScript in `resources/ui/` (`index.html`, `app.css`, `app.js`): no build step, no third party
  code, nothing loaded from another origin. Not under `static/`.
- `GET /ui` and `GET /ui/` redirect (302) to `index.html` with a relative `Location`.
- `GET /ui/config.json` returns `securityEnabled`, `tenantHeader` (only with tenancy and the `header` strategy),
  `defaultEventLimit` and `maxEventLimit`. Nothing secret.
- Responses carry `Content-Security-Policy` (`default-src 'self'`, no framing, no inline script or style),
  `Referrer-Policy: no-referrer` and `Cache-Control: no-cache`.
- With security on, `GET` and `HEAD` under `/ui` are public without being listed in `public-paths`. API rules are
  unchanged. The console is not part of the OpenAPI document.
- Web tests cover enabled with security, and disabled.
- The compose stack enables it.

### S13.2 Connection and errors

As a console user, I want to use my own identity so that I only see and do what I am allowed to.

- API URLs are relative to the page, so a gateway path prefix works.
- With security on, a field takes a pasted bearer token. With a `tenantHeader`, a field takes the tenant. Both are kept
  in `sessionStorage` only; applying them reloads the current page. [E15](#e15-console-sign-in) replaces the token
  field when a client is configured.
- Failures show status, `code` and `message` of the TMF630 body.
- Server values are inserted as text, never as HTML.
- Works with light and dark color schemes and on a 390 px wide screen without page scrolling sideways.

### S13.3 Topics and events

- Topic list with paging (50 per page, from `X-Total-Count`), exact name lookup and creation (name only).
- Topic page with tabs **Events**, **Publish** and **Subscriptions**, each with its own URL fragment. Deletion asks for
  confirmation in a page dialog; a 409 is shown.
- **Events:** filter in the S4.1 grammar (values URL-encoded, `&`, `=`, `!=` kept as operators), limit, lookup by id,
  expandable full JSON.
- **Publish:** JSON editor with an example; invalid JSON is reported without a request; the stored event is shown.

### S13.4 Subscriptions

- List with callback, filter, id and status. Status comes from the single hub read, at most four at a time, with a
  manual refresh.
- Create (callback, optional filter) and delete with confirmation.

### S13.5 Safe retries

- Every creation sends a random `Idempotency-Key`. The key is reused while the same body keeps failing and replaced
  after a success. It must not rely on a secure context.

---

## E14 TMF688 conformance

### S14.1 TMF base path

As an API client, I want the standard paths so that a generic TMF688 client works unchanged.

- Routes are served under `/tmf-api/event/v4`; `href`, OpenAPI document, console and documentation use it.
- `/tmf-api/eventManagement/v4` keeps working, with the same permissions and tenant resolution.

### S14.2 Attribute selection

- `?fields=a,b` on every `GET` returns those first level attributes plus `id` and `href`. `fields=none` returns `id`
  and `href`. Errors are never trimmed.

### S14.3 Attribute filtering

- Every collection filters on its first level attributes with the S4.1 grammar: values OR'ed, criteria AND'ed, a
  missing attribute matching only `!=`. Unknown attributes give 400.
- Hub collections accept `offset` and `limit` (1 to 1000, default all) with `X-Total-Count` and `X-Result-Count`.
- Hub `query` is unchanged: header attributes only, so delivery and `GET /event` stay identical for them.

### S14.4 Conditional mandatory attributes

- `source` and `reportingSystem` need `id`; each `relatedParty` needs `id` and `@referredType`; each
  `analyticCharacteristic` needs `name` and `value`. Wrong shapes and missing attributes give 400.

### S14.5 Topic notifications

As an integrator, I want to be told when topics appear and disappear.

- `POST /hub` (201), `DELETE /hub/{id}` (204, then 404), and `GET /hub`, `GET /hub/{id}`. Same body, validation, quota,
  idempotency and permission as topic hubs.
- Creating and deleting a topic writes `TopicCreateEvent` / `TopicDeleteEvent` to
  `topics.notification-topic` (`tmf688.registry.notifications`, one partition, created at startup, name reserved).
- Writing a notification is best effort and never fails the topic operation.
- An `/hub` listener is a connector on that topic with an empty `tmf688.hub.topic.id`. With tenancy it only receives
  notifications of its tenant (header `tmf.tenant`).

### S14.6 Automated conformance verification

As a maintainer, I want conformance checked on every build so that it cannot regress silently.

- The official Swagger file is vendored in the test resources. Expectations come from the reference documents, not from
  the implementation.
- `*ConformanceIT` covers the table in [Conformance](conformance.md#automated-verification) with both storage types,
  as part of `./mvnw verify`.
- Every deliberate deviation is documented; behavioural ones are pinned by a test.

---

## E15 Console sign-in

The console is a public OIDC client. The adapter stays a stateless resource server: it never sees a password, a code or
a refresh token, and keeps no session.

### S15.1 Sign-in configuration

As an operator, I want to register the console at my identity provider so that users no longer paste tokens.

- `ui.oidc.client-id` (`TMF688_UI_OIDC_CLIENT_ID`), default blank, turns sign-in on when `security.enabled` is true. The
  provider is `security.issuer-uri`; a blank issuer fails startup. Blank client id: S13.2 is unchanged.
- `ui.oidc.scope` (default `openid profile`) is what the console requests.
- `GET /ui/config.json` then has `signIn` with `issuer`, `clientId` and `scope`. There is no client secret.
- The `Content-Security-Policy` gets `connect-src 'self'` plus the issuer's origin, and those of
  `ui.oidc.extra-origins` for providers that spread their endpoints. An invalid origin fails startup.

### S15.2 Sign in

As a console user, I want to log in at my identity provider so that the console acts with my own permissions.

- Signed out, every page shows **Sign in** and no API request is made. The token field is hidden.
- Authorization code flow with PKCE (`S256`) and a random `state`. Endpoints come from discovery, whose `issuer` must be
  the configured one.
- The redirect URI is the page itself (`.../ui/index.html`), so a gateway prefix works. The user comes back to the page
  they left, and the code is removed from the address and the history.
- An answer whose `state` this tab did not create, or already used, is refused before anything else in it is used or
  shown. So is an answer with another `iss`. A refused login is shown.
- Tokens are kept in `sessionStorage`, and dropped when the issuer or client id changes.
- The header shows the user name of the ID token, for display only.
- PKCE needs a secure context: elsewhere than on HTTPS or `localhost`, the user is told so.

### S15.3 Sign out

As a console user, I want to sign out so that the next person at this browser cannot act as me.

- Tokens and displayed data are removed first, even if the provider is down. Then the provider's session is ended when
  discovery has an `end_session_endpoint`, and the user comes back to the console.

### S15.4 Demo and verification

- The Keycloak realm has a public client `tmf688-console` that requires PKCE, and users `console-admin` and
  `console-reader`. `docker-compose.yml` turns sign-in on.
- `OidcIT` runs the code flow, the renewal and both permissions with that client against a real Keycloak, CORS included.
- `oidc.js` has no DOM access and is tested with `node --test`, without dependencies, in its own CI job.

---

## E16 Console token renewal

### S16.1 Renew before expiry

As a console user, I want my session to continue while I work so that I am not interrupted every few minutes.

- A request made less than 30 seconds before expiry, or later, renews the access token first with the refresh token.
  Concurrent requests share one renewal. There is no timer: an idle tab does not keep a session alive.
- A rotated refresh token replaces the previous one; if the provider sends none, the previous one is kept.
- Signing out during a renewal wins.

### S16.2 Rejected tokens and end of session

As a console user, I want to know when I have to sign in again, without losing what I typed.

- A 401 leads to one renewal and one repetition of the request, with the same `Idempotency-Key`. A second 401 is shown.
- When the provider refuses the renewal (`invalid_grant`), or there is no refresh token and the access token has expired,
  the tokens are dropped and the user is asked to sign in again. The page stays as it is until they do.
- When the provider cannot be reached, the session is kept and the next request tries again.

---

## Later candidates

Not scheduled. See [Conformance](conformance.md).

- `EventCreateEvent` notifications on `/hub`, `TopicChangeEvent` (needs a topic update operation).
- Applying `Topic.contentQuery` (needs payload filtering).
- A run of the TM Forum CTK, if one becomes available.
- Payload filtering, listener handshake, a dead letter replay tool, a shared dispatcher connector for very high fan-out.
