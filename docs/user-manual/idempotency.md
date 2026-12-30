# Idempotent writes

Add an `Idempotency-Key` header to `POST /topic`, `POST /topic/{id}/event`, `POST /topic/{id}/hub` or `POST /hub` to make retries
safe, for example after a timeout or a 503. The header is optional: without it every request is executed.

`API` and `AUTHZ` (the access token header) are set as in [Getting started](getting-started.md#first-event).

```bash
KEY=$(uuidgen)
curl -si -H "$AUTHZ" -X POST $API/topic/<topicId>/event -H "Idempotency-Key: $KEY" \
  -H 'Content-Type: application/json' -d '{"eventType":"ProductCreateEvent","event":{}}'
# run it again: same 201 and same body, plus "Idempotency-Replayed: true", and nothing new is published
```

## Rules for clients

- Use a new random key (a UUID) for each logical operation, and the same key for its retries. Never reuse a key.
- A key is 1 to 255 visible ASCII characters.
- Retry with the same body. Property order and whitespace may differ, values may not.

## Answers

| Situation | Status | `code` |
|---|---|---|
| First request, or retry of a request that failed | normal answer | |
| Retry of a request that succeeded | 201, `Idempotency-Replayed: true` | |
| Same key, different body | 422 | `IDEMPOTENCY_KEY_REUSED` |
| Same key while the first request is still running | 409 | `IDEMPOTENCY_IN_PROGRESS` |
| Malformed key | 400 | `INVALID_REQUEST` |

Wait and retry on `IDEMPOTENCY_IN_PROGRESS`. A request that ends in an error does not consume its key.

## Scope and lifetime

A key belongs to one tenant, one authenticated caller (the token subject) and one operation on one topic. Two callers
using the same key do not interfere. Keys are remembered for 24 hours (`tmf688.idempotency.ttl`).

## Guarantees and limits

The id of the new topic, hub or event is derived from the key and the body. A retry of a half finished request
therefore targets the same resource:

- **Hubs and topics:** a retry never creates a second one.
- **Events:** a retry after an *ambiguous* failure (the adapter could not tell whether Kafka stored the event) may write
  it twice, with the same `eventId`. Consumers deduplicate on `eventId`, as they must anyway.
- An `id` or `eventId` you supply is kept. Supplying one does not by itself prevent duplicates: send the key.

With **Kafka storage** (the default):

- Two requests with the same key reaching two adapter instances at the same moment are both executed.
- Each instance remembers at most `max-entries` keys (100 000); the oldest are forgotten first.
- Another instance learns about a completed key within about half a second.

With **PostgreSQL storage** exactly one of two concurrent requests runs, whatever the instance. Use it when you publish
at high volume with keys or run several instances behind a load balancer that retries.

A replayed answer describes the resource as it was created, even if it was deleted since (publishing to a deleted topic
still answers 404). After a key has expired, sending it again with the same body executes the request again with the
same resource id.
