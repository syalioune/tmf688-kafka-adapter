# TMF688 conformance

**This implementation is not certified by TM Forum.** It is checked automatically against the documents below.

| Reference | Version |
|---|---|
| TMF688B Event Management API Conformance Profile | v4.0.0 (26-May-2021, pre-production) |
| TMF688 Event Management API User Guide | v4.0.0 (07-Dec-2020, pre-production) |
| [Swagger definition](https://github.com/tmforum-apis/TMF688-Event) | v4.0.0, copied unmodified into the test resources |

## Automated verification

`KafkaConformanceIT` and `PostgresConformanceIT` run `AbstractConformanceIT` against the full application with a real
Kafka and Connect, once per storage type. They are part of `./mvnw verify`, hence of CI. To run only them (Docker
needed):

```bash
./mvnw verify -Dit.test='*ConformanceIT' -Dsurefire.skip=true
```

| Checked | Source |
|---|---|
| Every provider operation of the Swagger file, its success status and query parameters | Swagger |
| `Topic`, `Topic_Create`, `Hub`, `Hub_Create` declare every Swagger attribute | Swagger |
| Mandatory resources, attributes and operations; 200, 201 and 404 | Profile |
| Mandatory input attributes, including those conditional on a parent | Profile |
| `?fields=` for every first level attribute on every GET | Profile |
| Attribute filtering on collections, criteria combined with AND | Profile |
| `TopicCreateEvent` and `TopicDeleteEvent` delivered to `/hub` listeners | User guide, Swagger |
| User guide samples | User guide |

This is the project's own reading of those documents, not the TM Forum Conformance Test Kit: no public CTK for TMF688
was found (searched in November 2026). TM Forum members can ask on [Engage](https://engage.tmforum.org/).

## Deviations

The first three and `contentQuery` are pinned by `deviation...` tests.

| Topic | Specification | This project |
|---|---|---|
| `relatedParty` in samples | User guide samples omit `@referredType` | The profile wins: 400 |
| `eventId` on publication | Profile: mandatory input | Generated when absent, so that simple producers keep working |
| Hub `query` on the payload | User guide: `event.alarm.alarmType=...` | 400. Filtering uses `eventType`, `domain`, `priority`, `correlationId`, `title` only |
| `Topic.headerQuery` | Filter applied to the events of the topic | Only the default `query` of the topic's hubs. Publication and `GET /event` are not filtered by it |
| `Topic.contentQuery` | Filter on the content of the events | Stored and returned, never applied: no payload filtering |
| `TopicChangeEvent` | One of the notifications | Never sent: the API has no operation that changes a topic |
| `EventCreateEvent` | Listed by the user guide, absent from the Swagger file | Not sent. Hubs of a topic receive the published events as they are |
| Registering a listener | User guide text mentions 204 and 409; its sample, the profile and the Swagger file say 201 | 201 |
| Notification delivery | not specified | Best effort: a notification that cannot be written to Kafka is logged and lost |
| `timeOccurred` | User guide spelling; the Swagger file says `timeOcurred` | Both accepted, `timeOcurred` always set |
| Filtering sub-resources | Optional | Not implemented |
| Collection of events | | Only the recent tail of a topic is searched |

## Extensions

- `Idempotency-Key` / `Idempotency-Replayed` headers and the 409 and 422 answers that go with them.
- 413, 422, 502 and 503 answers, with the TMF630 `Error` body. The Swagger file lists 500 as the only server error; 503
  tells the client that a dependency is down and that the request can be retried.
- `status` on a single hub read.
- `GET /hub` and `GET /hub/{id}` (the Swagger file only has `POST` and `DELETE`).
- `/tmf-api/eventManagement/v4`, the base path of earlier releases, is an alias of `/tmf-api/event/v4`.

## Using the generated document

The running adapter serves its own OpenAPI 3 document at `/v3/api-docs`. It describes what is implemented, with event
bodies as free-form objects. It is not the TM Forum contract.
