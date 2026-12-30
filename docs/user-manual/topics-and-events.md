# Topics and events

`API` and `AUTHZ` (the access token header) are set as in [Getting started](getting-started.md#first-event).

## Topics

```bash
curl -s -H "$AUTHZ" -X POST $API/topic -H 'Content-Type: application/json' -d '{"name":"ProductInventory"}'
curl -s -H "$AUTHZ" "$API/topic?name=ProductInventory"
curl -s -H "$AUTHZ" $API/topic/<topicId>
curl -s -H "$AUTHZ" -X DELETE $API/topic/<topicId>
```

Each TMF topic is a Kafka topic named `tmf688.<slug of the name>`. Names that map to the same Kafka topic, or to one
the adapter uses itself, are refused. A topic with hubs cannot be deleted (409). Deleting a topic keeps its Kafka topic
and events unless `tmf688.topics.delete-kafka-topic=true`. In that case, a 503 means that Kafka did not confirm the
deletion: the topic is still listed, and the request can be repeated.

## Publishing

```bash
curl -s -H "$AUTHZ" -X POST $API/topic/<topicId>/event -H 'Content-Type: application/json' -d '{
  "eventType":"ProductCreateEvent","domain":"Commercial","correlationId":"order-17",
  "event":{"product":{"id":"P-42"}}}'
```

- `eventType` and `event` (an object) are mandatory.
- When present, `source` and `reportingSystem` need an `id`, each `relatedParty` an `id` and `@referredType`, and each
  `analyticCharacteristic` a `name` and `value`.
- The adapter fills `id`, `eventId`, `eventTime`, `timeOcurred` (the TMF688 v4 spelling) and `href` when missing.
  `href` is always set by the server. Other attributes are kept as sent.
- The 201 response is sent once Kafka has stored the event.
- Events with the same `correlationId` keep their order.

Send an [`Idempotency-Key`](idempotency.md) if you may retry.

## Reading recent events

```bash
curl -s -H "$AUTHZ" "$API/topic/<topicId>/event?eventType=ProductCreateEvent&limit=10"
curl -s -H "$AUTHZ" $API/topic/<topicId>/event/<eventId>
```

Results are newest first and use the [filter grammar](subscriptions.md#filter-grammar). Some further attributes such
as `eventId` can be filtered here too, and every `GET` accepts `fields=`: see the
[API reference](../specs/api.md#attribute-selection-filtering-and-paging). This is a bounded view of the
tail of the topic (`events.retrieve-scan-depth` records per partition), not a search engine: older events answer 404.
