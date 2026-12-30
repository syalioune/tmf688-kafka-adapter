# TMF688 Event Management adapter over Kafka

A TMF688 (v4) Event Management API on top of Apache Kafka, with webhook delivery through Kafka Connect HTTP sink
connectors.

!!! warning "Pre-1.0"
    Authentication is **off by default** outside the demo stack. Read [Operations](operations.md) before deploying. This project is not
    affiliated with or certified by TM Forum, see [Conformance](conformance.md).

| You want to | Read |
|---|---|
| Run it and send a first event | [Getting started](user-manual/getting-started.md) |
| Work from a browser | [Web console](user-manual/web-console.md) |
| Work from an API client | [Bruno and Postman](user-manual/api-collections.md) |
| Use the API | [Topics and events](user-manual/topics-and-events.md), [Subscriptions](user-manual/subscriptions.md) |
| Retry writes safely | [Idempotent writes](user-manual/idempotency.md) |
| Protect it | [Authentication](user-manual/authentication.md), [Multi-tenancy](user-manual/multi-tenancy.md) |
| Choose where state lives | [Storage](specs/storage.md) |
| Look up a status code or a property | [API reference](specs/api.md), [Configuration](specs/configuration.md) |
| Run it in production | [Operations](operations.md) |
| Understand the design | [Architecture](implementation-plan.md) |

## How it works

```
 Producer ──▶ adapter ──▶ Kafka topic ──▶ Kafka Connect ──POST──▶ listener
                │                          (one HTTP sink connector per hub, filtering on headers)
                └──▶ topic metadata, hubs, idempotency records: Kafka (default) or PostgreSQL
```
