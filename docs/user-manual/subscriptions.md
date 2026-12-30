# Subscriptions

A hub registers a listener URL on a topic. The adapter creates one Kafka Connect HTTP sink connector for it, which
POSTs each matching event to the callback, one event per request.

`API` and `AUTHZ` (the access token header) are set as in [Getting started](getting-started.md#first-event).

```bash
curl -s -H "$AUTHZ" -X POST $API/topic/<topicId>/hub -H 'Content-Type: application/json' \
  -d '{"callback":"https://listener.example.com/events","query":"eventType=ProductCreateEvent&domain!=Internal"}'
curl -s -H "$AUTHZ" $API/topic/<topicId>/hub
curl -s -H "$AUTHZ" $API/topic/<topicId>/hub/<hubId>        # includes "status", the connector state
curl -s -H "$AUTHZ" -X DELETE $API/topic/<topicId>/hub/<hubId>
```

A hub created without `query` takes the `headerQuery` of its topic, and shows it as its own `query`. A `query` replaces
it entirely, and there is no way to ask for everything on a topic that has a `headerQuery`, short of a criterion that
excludes nothing such as `eventType!=none`. The topic's `contentQuery` is not applied.

The callback must use `https` and resolve to a public address, unless the operator relaxed the checks.

## Topic notifications

A hub registered at API level is told when topics are created or deleted, not about their events:

```bash
curl -s -H "$AUTHZ" -X POST $API/hub -H 'Content-Type: application/json' \
  -d '{"callback":"https://listener.example.com/topics","query":"eventType=TopicCreateEvent,TopicDeleteEvent"}'
curl -s -H "$AUTHZ" $API/hub
curl -s -H "$AUTHZ" -X DELETE $API/hub/<hubId>
```

The payload is described in the [API reference](../specs/api.md#topic-notifications). A topic operation succeeds even if
its notification cannot be written.

## What a listener must do

- Answer with a 2xx status quickly. Failures are retried, and later events of the hub wait meanwhile.
- Deduplicate on `eventId`: delivery is at-least-once.
- When retries are exhausted the event goes to the hub's dead letter topic and the hub stays `RUNNING`.

## Filter grammar

```
query     := criterion ( '&' criterion )*
criterion := field ( '=' | '!=' ) value ( ',' value )*
field     := eventType | domain | priority | correlationId | title
```

Values in a criterion are OR'ed. Criteria are AND'ed. Unknown fields are rejected with a 400.
An absent or empty query matches everything. A query such as `eventType=A,B&domain!=Internal` produces:

```properties
transforms=tmf688f0,tmf688f1
transforms.tmf688f0.type=org.apache.kafka.connect.transforms.Filter
transforms.tmf688f0.predicate=tmf688p0
transforms.tmf688f0.negate=true
predicates.tmf688p0.type=com.syalioune.tmf688.connect.HeaderValueMatches
predicates.tmf688p0.header.name=tmf.eventType
predicates.tmf688p0.values=A,B
transforms.tmf688f1.negate=false          # '!=' drops matching records
predicates.tmf688p1.header.name=tmf.domain
predicates.tmf688p1.values=Internal
```

Values are trimmed. An event without the filtered attribute does not match `=` and is kept by `!=`. Filtering looks at
Kafka headers only, never at the payload.
