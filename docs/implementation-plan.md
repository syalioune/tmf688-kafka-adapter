# TMF688 Event Management adapter over Kafka — Implementation plan

## 1. Goal and scope

Expose the **TMF688 Event Management API (v4)** on top of Apache Kafka:

| Capability | TMF688 resource | Kafka / Connect mapping |
|---|---|---|
| Topic management | `POST/GET/DELETE /topic` | One Kafka topic per TMF Topic + a compacted registry topic for metadata |
| Event publication | `POST /topic/{topicId}/event` | Idempotent Kafka producer, filterable attributes copied to record headers |
| Event retrieval | `GET /topic/{topicId}/event` | Bounded tail read with a group-less consumer, same filter grammar |
| Subscription (hub) | `POST/GET/DELETE /topic/{topicId}/hub` | **One Kafka Connect HTTP sink connector per hub** |
| Webhook delivery + filtering | (listener side) | HTTP sink POSTs the event; `Filter` SMT + custom header predicate drops non-matching events |

Out of scope for v1: content-based filtering on the event payload (JSONPath), listener handshake/verification,
TMF688 v5 resource names.

Conformance with the TMF688B v4.0.0 profile was added after v1 (see [Conformance](conformance.md)).

Multi-tenancy was added after v1 as an opt-in: logical isolation on a shared Kafka and Connect cluster, with the owner
stored on the registry entry and in the hub connector config (see the user manual).

authN/authZ was added after v1 as an opt-in OIDC resource server (see the user manual); a gateway remains an alternative.

A web console was added after v1 as an opt-in (see [Web console](#web-console)).

Monitoring (Prometheus alert rules and Grafana dashboards) was added after v1 (see [Operations](operations.md)).

**Stack:** Java 25 (LTS), Spring Boot 4.1.x (Spring Framework 7, Jackson 3, Spring Kafka 4), Apache Kafka 4.x (KRaft),
Kafka Connect distributed mode, Aiven HTTP Sink connector (Apache-2.0) by default, Confluent HTTP Sink as an option.

## 2. Architecture

```
            ┌──────────────────────── tmf688-adapter (stateless, N replicas) ────────────────────────┐
 Producer ─▶│ EventController ─▶ EventPublisher ──(headers: tmf.eventType, tmf.domain, …)──▶ Kafka   │
            │ TopicController ─▶ TopicService ─▶ TopicRegistry ◀─▶ tmf688.registry.topic (compacted)│
 Subscriber▶│ HubController   ─▶ HubService ─▶ ConnectClient ──REST──▶ Kafka Connect cluster        │
            └────────────────────────────────────────────────────────────────────────────────────────┘
                                                                        │ one connector per hub
                                                                        ▼
            Kafka topic ─▶ [Filter SMT + HeaderValueMatches predicate]* ─▶ HTTP sink ─POST─▶ callback
```

Key decisions:

Decisions 1 and 2 describe the default storage type. With `tmf688.storage.type=postgres` the database holds topics and
hubs, and connectors are derived from it: see [Storage](specs/storage.md).

1. **Kafka Connect is the source of truth for hubs.** A hub *is* a connector named `tmf688-hub-<uuid>`.
   The TMF fields (`topicId`, `callback`, `query`) are stored as extra keys in the connector config (`tmf688.hub.*`),
   which Connect persists in its config topic. No database, no dual-write between a DB and Connect.
   With multi-tenancy the name carries the tenant (`tmf688-hub-<tenant>-<uuid>`); hubs created before keep theirs.
2. **Topic metadata lives in a compacted Kafka topic** (`tmf688.registry.topic`), materialised in memory by every
   adapter instance (KTable-style reader on a virtual thread). Writes are synchronous (`acks=all`) and applied
   locally immediately (read-your-writes on the instance that served the request).
3. **Filtering runs inside Connect, on headers only.** The publisher copies the filterable Event attributes into
   Kafka headers, so the predicate never deserialises the payload. Non-matching records are dropped before the
   HTTP call; consumer offsets still advance.
4. **One connector per hub** gives isolation: independent consumer group (offsets), retries, back-pressure, DLQ and
   status per subscriber. A slow or dead callback never blocks the others. The cost (one consumer group and one task
   per hub) is acceptable up to a few hundred hubs per Connect cluster; beyond that, see §8.
5. **Pluggable connector flavour** via a `HttpSinkConfigFactory` strategy: `aiven` (default, OSS) or `confluent`
   (requires a Confluent licence).

## 3. Modules

```
tmf688-kafka-adapter/
├── pom.xml                       parent (spring-boot-starter-parent 4.1.x)
├── tmf688-connect-smt/           Kafka Connect plugin: HeaderValueMatches predicate (compiled --release 17)
├── tmf688-adapter/               Spring Boot 4 application (Java 25)
├── collections/                  Bruno and Postman requests with assertions, run by CI
├── docs/                         MkDocs site: user manual and specifications
└── deploy/                       docker-compose: Kafka (KRaft), Connect + plugins, adapter, Keycloak, PostgreSQL,
                                  echo listener, Kafbat UI, pgweb; monitoring overlay
```

The SMT is compiled for Java 17 so it runs on any Kafka 4.x Connect worker regardless of the adapter's JDK.

### Web console

`tmf688.ui.enabled=true` serves a single page application from the adapter at `/ui/`. It is plain HTML, CSS and
JavaScript with no build step and no third party code, so it adds no module, toolchain or runtime dependency. It only
calls the public API with the user's own token, so it adds no new access path and no server side session. Users sign in
from the browser (`oidc.js`, public client, authorization code flow with PKCE) rather than through a login handled by the
adapter, which would need sessions, cookies and CSRF protection; the price is a refresh token in the tab's session
storage, behind a strict Content Security Policy. Files live in
`resources/ui/`, outside `static/`, so that nothing is served while it is disabled.

## 4. API contract (base path `/tmf-api/event/v4`, alias `/tmf-api/eventManagement/v4`)

| Method | Path | Result |
|---|---|---|
| POST | `/topic` | 201 Topic — creates Kafka topic `tmf688.<slug(name)>`; 409 if name exists; 400 if the name is reserved |
| GET | `/topic` | 200 Topic[] — `?name=`, `offset`, `limit`; `X-Total-Count`, `X-Result-Count` |
| GET | `/topic/{id}` | 200 Topic / 404 |
| DELETE | `/topic/{id}` | 204; 409 if hubs still exist; Kafka topic kept unless `tmf688.topics.delete-kafka-topic=true`, then 503 if Kafka does not confirm its deletion |
| POST | `/topic/{id}/event` | 201 Event — server fills `id`, `eventId`, `eventTime`, `timeOcurred`, `href` |
| GET | `/topic/{id}/event` | 200 Event[] — latest events, `?limit=`, `offset` + filter params (`eventType=A,B&domain=X`) |
| GET | `/topic/{id}/event/{eventId}` | 200 Event, or 404 when unknown or older than the scanned tail |
| POST | `/topic/{id}/hub` | 201 Hub — creates the HTTP sink connector |
| GET | `/topic/{id}/hub` | 200 Hub[] — `offset`, `limit` |
| GET | `/topic/{id}/hub/{hubId}` | 200 Hub (+ extension field `status` = connector state) |
| DELETE | `/topic/{id}/hub/{hubId}` | 204 — deletes the connector |
| POST/GET/DELETE | `/hub`, `/hub/{hubId}` | listeners of topic notifications: a connector on `tmf688.registry.notifications` |

Every GET supports `?fields=`; every collection filters on first level attributes. On events, attributes without a
record header (`id`, `eventTime`, `description`, …) are matched on the stored JSON and cannot be used in hub queries.
See [API reference](specs/api.md).

Errors follow the TMF630 `Error` shape (`code`, `reason`, `message`, `status`).

## 5. Event publication

- Validation: `eventType` mandatory; `event` (payload) mandatory; a `relatedParty`, `source`, `reportingSystem` or
  `analyticCharacteristic` that is given must be complete.
- Enrichment: `id`/`eventId` = UUID if absent, `eventTime` = now (UTC), `timeOcurred` defaults to `eventTime`
  (the spelling `timeOccurred` is also accepted as input).
- Record key: `correlationId` if present, else `eventId` → per-correlation ordering.
- Record value: the full TMF Event as JSON (this is exactly what the listener receives).
- Headers: `tmf.id`, `tmf.eventId`, `tmf.eventType`, `tmf.domain`, `tmf.priority`, `tmf.correlationId`, `tmf.title`
  plus CloudEvents binary-mode headers (`ce_specversion`, `ce_id`, `ce_type`, `ce_source`, `ce_time`) for interop
  with non-TMF consumers, and `content-type`.
- Producer: `acks=all`, `enable.idempotence=true`, synchronous send with timeout → 201 only once the event is durable.
- Client retries: optional `Idempotency-Key` on the four `POST` operations, see
  [Idempotent writes](user-manual/idempotency.md). Only a fingerprint and a timestamp are stored; resource ids are
  derived from the key and the body (scoped by tenant, caller and operation), which makes replays rebuildable and half
  finished writes repeatable.

## 6. Subscription and filtering

### 6.1 Query grammar (basic filtering)

```
query     := criterion ( '&' criterion )*
criterion := field ( '=' | '!=' ) value ( ',' value )*
field     := eventType | domain | priority | correlationId | title
```

- Values within a criterion are OR'ed, criteria are AND'ed: `eventType=ProductCreateEvent,ProductDeleteEvent&domain=Commercial`.
- Empty/absent query → receive everything.
- Unknown field or malformed criterion → **400** (never silently subscribe to everything).
- A hub without `query` takes the `headerQuery` of its topic, as it is at subscription time.
- A hub query containing `${` is rejected, so that Connect never expands it as a config placeholder.
- The same parser drives `GET /event` filtering in the adapter, so retrieval and delivery behave identically.

### 6.2 Translation to Connect

Each criterion `i` becomes one `Filter` SMT with its own predicate:

```properties
transforms=tmf688f0,tmf688f1
transforms.tmf688f0.type=org.apache.kafka.connect.transforms.Filter
transforms.tmf688f0.predicate=tmf688p0
transforms.tmf688f0.negate=true      # '=' → drop when the header does NOT match
predicates=tmf688p0,tmf688p1
predicates.tmf688p0.type=com.syalioune.tmf688.connect.HeaderValueMatches
predicates.tmf688p0.header.name=tmf.eventType
predicates.tmf688p0.values=ProductCreateEvent,ProductDeleteEvent
```

`!=` uses `negate=false` (drop when it matches). A missing header never matches.
With multi-tenancy, API level hubs (`/hub`) get one more filter on `tmf.tenant`, because the notification topic is
shared by all tenants.
The predicate is ~80 lines, has no dependencies beyond `connect-api`, and is deployed in the worker `plugin.path`.

### 6.3 HTTP sink connector config (Aiven flavour)

| Key | Value | Why |
|---|---|---|
| `topics` | Kafka topic of the TMF Topic | |
| `http.url` | hub `callback` | |
| `batching.enabled` | `false` | TMF listeners expect one Event per POST |
| `http.headers.content.type` | `application/json` | |
| `key/value/header.converter` | `StringConverter` | payload forwarded byte-for-byte; headers compared as strings |
| `consumer.override.auto.offset.reset` | `latest` | subscribers receive events published after subscription |
| `max.retries`, `retry.backoff.ms` | from properties | delivery retries |
| `errors.tolerance`, `errors.deadletterqueue.topic.name` | `all`, `tmf688.dlq.<hubId>` (`tmf688.dlq.<tenant>.<hubId>` with multi-tenancy) | poison records / SMT errors |
| `tmf688.hub.*`: `id`, `topic.id`, `callback`, `query`; `tenant`, `type`, `base-type`, `schema-location` when set | TMF data | hub source of truth |

Worker requirement: `connector.client.config.override.policy=All` (for the consumer override).

### 6.4 Callback validation (SSRF guard)

Connect workers will call arbitrary URLs, so the adapter validates callbacks before creating a connector:
`https` only (unless `allow-http=true`), no credentials in the URL, optional host allow-list (global and per tenant),
rejection of loopback, link-local, private and reserved addresses after DNS resolution. Network egress policies on the Connect workers remain the real control.

## 7. Delivery semantics

- **At-least-once** to the listener (Connect commits offsets after successful `put`); listeners must deduplicate on `eventId`.
- Ordering per key per partition with `tasks.max=1` (default); configurable for throughput.
- Retry exhaustion (Aiven flavour) → the record goes to the hub DLQ and the task keeps `RUNNING`; visible through the
  dead letter metrics (see `docs/operations.md`). A task goes `FAILED` on errors that are not per record.
  Restart via Connect REST or by deleting/recreating the hub. SMT/conversion errors go to the hub DLQ.

## 8. Risks and mitigations

| Risk | Mitigation |
|---|---|
| Hundreds/thousands of hubs → many consumer groups/tasks | Size the Connect cluster; for very high fan-out, move to a shared "dispatcher" connector with routing (future) |
| Connect REST unavailable during subscribe | 503 returned. Retry with the same `Idempotency-Key`: without it each `POST` gets a new hub id, so a retry after a lost response can create a second hub and deliver twice |
| Registry topic replay time on startup | Small compacted topic; readiness waits for catch-up with a timeout |
| Header-only filtering is limited | Documented; payload filtering can be added with Confluent `Filter$Value` (JSONPath) in the confluent flavour |
| Kafka topic deletion is destructive | Disabled by default; registry tombstone only |

## 9. Delivery steps

1. Parent POM + `tmf688-connect-smt` predicate with unit tests.
2. Adapter skeleton: properties, Kafka beans, Connect `RestClient`, TMF630 error handler.
3. Topic registry (compacted topic reader/writer) + Topic API.
4. Event publisher + header mapping + Event API (POST).
5. Query parser/matcher + bounded event reader (GET events).
6. Connector config factories (Aiven, Confluent) + callback validator + Hub API.
7. Unit tests: parser, matcher, config factory, callback validator, predicate.
8. docker-compose stack (Kafka KRaft, Connect with Aiven connector + SMT, adapter, echo listener) and README walkthrough.
9. Done after v1: Testcontainers tests, opt-in OIDC, runtime OpenAPI. Conformance is checked by `*ConformanceIT`; a TM Forum CTK run is open until one is available.
