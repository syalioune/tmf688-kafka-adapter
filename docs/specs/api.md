# API reference

Base path: `/tmf-api/event/v4`. `/tmf-api/eventManagement/v4`, used by earlier releases, is an alias of it. The running
adapter serves its OpenAPI document at `/v3/api-docs` and Swagger UI at `/swagger-ui.html`. A copy of the document is
published here: [openapi.json](openapi.json).

| Method | Path | Success | Permission (when authentication is on) |
|---|---|---|---|
| `POST` | `/topic` | 201 Topic | `tmf688:admin` |
| `GET` | `/topic` | 200 Topic[] | `tmf688:read` |
| `GET` | `/topic/{id}` | 200 Topic | `tmf688:read` |
| `DELETE` | `/topic/{id}` | 204 | `tmf688:admin` |
| `POST` | `/topic/{id}/event` | 201 Event | `tmf688:publish` |
| `GET` | `/topic/{id}/event` | 200 Event[] | `tmf688:read` |
| `GET` | `/topic/{id}/event/{eventId}` | 200 Event | `tmf688:read` |
| `POST` | `/topic/{id}/hub` | 201 Hub | `tmf688:subscribe` |
| `GET` | `/topic/{id}/hub` | 200 Hub[] | `tmf688:subscribe` |
| `GET` | `/topic/{id}/hub/{hubId}` | 200 Hub with `status` | `tmf688:subscribe` |
| `DELETE` | `/topic/{id}/hub/{hubId}` | 204 | `tmf688:subscribe` |
| `POST` | `/hub` | 201 Hub, listener of topic notifications | `tmf688:subscribe` |
| `GET` | `/hub` | 200 Hub[] | `tmf688:subscribe` |
| `GET` | `/hub/{hubId}` | 200 Hub with `status` | `tmf688:subscribe` |
| `DELETE` | `/hub/{hubId}` | 204 | `tmf688:subscribe` |

The `POST` operations that create a resource accept [`Idempotency-Key`](../user-manual/idempotency.md).

With `tmf688.ui.enabled=true` the adapter also serves the [web console](../user-manual/web-console.md) under `/ui/`. It
is a client of this API, not part of it, and is not in the OpenAPI document.

## Attribute selection, filtering and paging

| Parameter | Applies to | Behaviour |
|---|---|---|
| `fields=a,b` | every `GET` | only these first level attributes, plus `id` and `href`; `fields=none` gives those two |
| `<attribute>=v1,v2`, `<attribute>!=v` | every collection | values OR'ed, criteria AND'ed; a missing attribute matches only `!=`; unknown attribute: 400 |
| `offset`, `limit` | every collection | see below |

| Collection | Filterable attributes | `offset` / `limit` | Count headers |
|---|---|---|---|
| `/topic` | `id`, `href`, `name`, `contentQuery`, `headerQuery`, `@type`, `@baseType`, `@schemaLocation` | `0` / `100` (1 to 1000) | `X-Total-Count`, `X-Result-Count` |
| `/hub`, `/topic/{id}/hub` | `id`, `href`, `callback`, `query`, `@type`, `@baseType`, `@schemaLocation` | `0` / all (1 to 1000) | `X-Total-Count`, `X-Result-Count` |
| `/topic/{id}/event` | `eventType`, `domain`, `priority`, `correlationId`, `title`, `id`, `href`, `eventId`, `eventTime`, `timeOcurred`, `description`, `@type`, `@baseType`, `@schemaLocation` | `0` / `50` (1 to 500), newest first | `X-Result-Count` |

Encode values in the URL (a comma always separates values). Only the first five event attributes can be used in a hub
`query`.

## Event attributes checked on publication

| Attribute | Rule |
|---|---|
| `eventType`, `event` (object) | mandatory |
| `source`, `reportingSystem` | when present: an object with `id` |
| `relatedParty` | when present: an array of objects with `id` and `@referredType` |
| `analyticCharacteristic` | when present: an array of objects with `name` and `value` |

## Topic notifications

Listeners registered with `POST /hub` receive one `POST` per notification. Their `query` uses the same grammar as other
hubs, for example `eventType=TopicDeleteEvent`.

```json
{"id":"…","eventId":"…","eventTime":"2026-11-28T10:00:00Z","eventType":"TopicCreateEvent",
 "timeOcurred":"2026-11-28T10:00:00Z","@type":"TopicCreateEvent",
 "event":{"topic":{"id":"…","href":"…","name":"ProductInventory","@type":"Topic"}}}
```

`eventType` is `TopicCreateEvent` or `TopicDeleteEvent`. Delivery from Kafka is at-least-once, but writing the
notification is best effort: see [Conformance](../conformance.md#deviations).

## Errors

Errors use the TMF630 `Error` shape (`code`, `reason`, `message`, `status`).

| Status | When |
|---|---|
| 400 | invalid body, query, filter, callback, `offset`, `limit` or `Idempotency-Key` |
| 401 / 403 | missing or insufficient token, unknown tenant, quota exceeded (`QUOTA_EXCEEDED`) |
| 404 | unknown resource, or one belonging to another tenant |
| 409 | duplicate topic name, topic with hubs, `IDEMPOTENCY_IN_PROGRESS` |
| 413 | body larger than `api.max-request-size` or than Kafka accepts |
| 422 | `IDEMPOTENCY_KEY_REUSED` |
| 502 | Kafka Connect rejected the request |
| 503 | Kafka, Connect or the database unavailable, or too many concurrent reads: retry later |

With `topics.delete-kafka-topic=true`, `DELETE /topic/{id}` answers 503 when Kafka does not confirm the deletion of the
Kafka topic. The topic then stays listed: repeat the request.

## Kafka record of an event

| Part | Content |
|---|---|
| Key | `correlationId`, else `eventId` |
| Value | the TMF Event JSON, exactly what listeners receive |
| Headers | `tmf.id`, `tmf.eventId`, `tmf.eventType`, `tmf.domain`, `tmf.priority`, `tmf.correlationId`, `tmf.title` (when present), CloudEvents `ce_*` |

Notifications are records of the same shape in `tmf688.registry.notifications`, keyed by topic id, with the extra header
`tmf.tenant` when multi-tenancy is on.
