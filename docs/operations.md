# Running in production

The compose file is a demo. This page lists what to change.

## Security

| Area | Action |
|---|---|
| API access | Authentication is off by default. Set `tmf688.security.enabled=true` with an issuer and an **audience** (see [Authentication](user-manual/authentication.md)), or expose the adapter only through a gateway that does the same job. Rate limits belong in the gateway: the adapter has none for publishing or hub creation. |
| TLS | The adapter listens on plain HTTP. Terminate TLS in front of it (and set `server.forward-headers-strategy` so that generated metadata uses the public URL), or configure `server.ssl.*`. Bearer tokens must never cross a network in clear text. |
| API documentation | `/v3/api-docs` and `/swagger-ui.html` are public even with authentication on. Set `TMF688_OPENAPI_ENABLED=false` if that is not wanted. |
| Web console | Off by default. `tmf688.ui.enabled=true` serves public static files under `/ui/`; the data still needs a token. [Sign-in](user-manual/web-console.md#configuring-sign-in) needs a public client at the identity provider and HTTPS. Without authentication it gives anyone who reaches the adapter a point-and-click way to publish, subscribe and delete (see [Web console](user-manual/web-console.md)). |
| Tenancy | Off by default: any caller with `tmf688:subscribe` can list and delete every hub. See [Multi-tenancy](user-manual/multi-tenancy.md). It isolates the API only: Kafka and Connect are shared, so keep direct access to them away from tenants. With the `header` strategy, the gateway must overwrite the header and be the only way in. |
| Kafka | Use TLS and SASL (`SPRING_KAFKA_SECURITY_PROTOCOL`, `SPRING_KAFKA_PROPERTIES_SASL_MECHANISM`, ...), plus the matching `producer.`, `consumer.` and plain settings on the Connect workers. Grant ACLs on the `tmf688.` prefix only. |
| Connect REST | Keep it on a private network reachable only by the adapter. Enable TLS and auth, then set `KAFKA_CONNECT_URL`, `KAFKA_CONNECT_USERNAME` and `KAFKA_CONNECT_PASSWORD`. |
| Listener credentials | Values in `tmf688.connect.extra-config` are stored in every hub connector config. Use a Connect [config provider](https://kafka.apache.org/documentation/#connect_configuration) and put `${provider:path:key}` placeholders there, not secrets. The same credentials are sent to **every** callback, so combine them with `tmf688.callback.allowed-hosts`. |
| Database | With `postgres` storage, hub callback URLs (possibly with tokens) are in `tmf688_hub`. Give the adapter its own database user. |
| Egress | Block the Connect workers from reaching internal networks and cloud metadata endpoints. Keep `allow-http=false` and `block-private-networks=true`. |
| Actuator | Health and info are always public. `/actuator/prometheus` is open when authentication is off, and needs `tmf688:metrics` when it is on: give the scraper its own client with only that permission (see `deploy/monitoring/prometheus-oidc.yml`). |

## Availability and sizing

- Use replication factor 3 (`TMF688_TOPIC_RF=3`, applies to event, registry and DLQ topics) with `min.insync.replicas=2`.
  Set it before the first start: existing topics keep their replication factor.
- Set the three `*.storage.replication.factor` values in `connect-distributed.properties` to 3, and set that
  file's `bootstrap.servers` and `rest.advertised.host.name` for your environment. Run at least two workers.
- Run at least two adapter replicas. They are stateless.
- Decide on the [storage type](specs/storage.md) before the first use: there is no migration between them. With
  `postgres`, run the database highly available, back it up, use TLS (`?sslmode=verify-full` in the URL) and size the
  pools: instances x `max-pool-size` connections.
- Each hub costs one connector, one task and one consumer group. Plan for a few hundred hubs per Connect cluster.
- Set `TMF688_PUBLIC_BASE_URL` to the gateway URL, because it is used in every `href`.
- Set retention on the `tmf688.` topics. The adapter creates them with the broker defaults.

## Monitoring

`deploy/monitoring/` holds the Grafana dashboards, the Prometheus alert rules and their tests. They need three
scrape jobs, whose names the rules rely on:

| Job | Source |
|---|---|
| `tmf688-adapter` | the adapter's `/actuator/prometheus` |
| `tmf688-connect` | each Connect worker, through the Prometheus JMX exporter with `deploy/connect/jmx-exporter.yml`. The image ships the agent; enable it with `KAFKA_OPTS=-javaagent:/opt/jmx/agent.jar=9404:/opt/jmx/config.yml` and keep the port private. |
| `tmf688-kafka-exporter` | [kafka_exporter](https://github.com/danielqsj/kafka_exporter), filtered to `^connect-tmf688-hub-.*` |

| Alert | Severity | What to do |
|---|---|---|
| `Tmf688AdapterDown`, `Tmf688ConnectDown` | critical | Restore the instance or the scrape. |
| `Tmf688TopicRegistryUnhealthy` | critical | Check the adapter's access to the registry topic, or to PostgreSQL with that storage type. |
| `Tmf688HighServerErrorRate` | critical | Look for 502/503: Kafka or Connect. |
| `Tmf688HubTaskFailed` | critical | Read the task trace, then `POST /connectors/{name}/restart?includeTasks=true&onlyFailed=true`. |
| `Tmf688DeadLetterWriteFailed` | critical | Events may be lost. Check the DLQ topic and its ACLs. |
| `Tmf688HubDeadLetters` | warning | The listener is down or rejects events. Replay from the hub dead letter topic (`tmf688.dlq.*`) once fixed (no tool is provided). |
| `Tmf688HubLagHigh` | warning | Slow or failing listener. |
| `Tmf688SlowPublish`, `Tmf688ProducerErrors`, `Tmf688HeapNearLimit`, `Tmf688LagExporterDown` | warning | Capacity or broker health. |

Thresholds are starting points, and routing to people (Alertmanager) is yours to configure.

Delivery behaviour to keep in mind:

- A failing listener does **not** fail the hub. With the Aiven flavour each event is retried
  (`max-retries` x `retry-backoff-ms`, about 30 s by default), dead-lettered, and the hub stays `RUNNING`. While it
  retries, later events of that hub wait, so its lag grows.
- Dead letter topics are not deleted with their hub, and neither are consumer groups. The lag recording rule ignores
  groups without a connector.
- Rules and dashboards select connectors named `tmf688-hub-*`. Adjust them if you change `connector-prefix`.

Set `LOGGING_STRUCTURED_FORMAT_CONSOLE=ecs` for JSON logs.

## Upgrades

- TMF688 conformance release:
    - the adapter creates `tmf688.registry.notifications` at startup: grant it the rights to create and write it, and the
      Connect workers the right to read it;
    - with PostgreSQL and `initialize-schema=false`, apply `tmf688-postgres.sql` again (new columns);
    - a topic whose `headerQuery` is not a valid filter query now refuses hubs that give no `query`: delete and
      recreate it;
    - events with an incomplete `relatedParty`, `source`, `reportingSystem` or `analyticCharacteristic` are now rejected;
    - `href` values now start with `/tmf-api/event/v4`. The old path still answers: a gateway must route both;
    - with multi-tenancy, a `/hub` listener registered while tenancy was disabled receives the notifications of all
      tenants: delete such listeners before enabling it.
- The first version with idempotency support creates the topic `tmf688.registry.idempotency` at startup (Kafka
  storage): grant the adapter the rights to create and use it, or set `tmf688.idempotency.enabled=false`.
- Roll out the `tmf688-connect-smt` jar to all workers **before** an adapter version that needs it.
- Hub connector configs are written once. A new adapter version does not rewrite existing hubs; recreate them if
  the release notes say so.

## Known limits

- Multi-tenancy: topic names are shared by all tenants (a 409 reveals that a name is taken). Quotas hold per instance.
  A name left over from before tenancy was enabled can only be reused by the default tenant; if that tenant and another
  one create it at the same moment on two instances, both can get the same Kafka topic.
- Multi-tenancy: there is no per-tenant rate limit, and no Kafka quota or ACL per tenant.
- With Kafka storage, topic name uniqueness is guaranteed per adapter instance only. Concurrent creations of the
  same name on two instances can both succeed.
- With Kafka storage, idempotency keys are not atomic across instances, see
  [Idempotent writes](user-manual/idempotency.md#guarantees-and-limits).
- Hub quotas hold per instance with both storage types.
- With multi-tenancy, if a topic creation fails after the Kafka topic was made but before its metadata was stored,
  a tenant other than the default one cannot take that name until the Kafka topic is removed.
- With `delete-kafka-topic=true`, the adapter needs the Kafka right to delete topics: without it, `DELETE /topic/{id}`
  keeps answering 503. After a timeout Kafka may still finish the deletion: the topic stays listed, without its events,
  until the request is repeated.
- With `delete-kafka-topic=false`, creating a topic with the name of a deleted one reuses its Kafka topic,
  including the old events.
- `GET /event` and `GET /event/{eventId}` only see the tail of each partition (`retrieve-scan-depth`). The `href`
  of an older event answers 404.
- With the `confluent` flavour, a delivery that exhausts its retries is reported to the `.http-errors` topic and
  skipped; the task does not fail.
- There is no listener handshake and no payload (JSONPath) filtering.
- An event whose client-supplied `id` contains `/`, `;` or `%` is stored and delivered, but its `href` cannot be
  fetched: the server rejects such characters in a path.
- Specification gaps are listed in [conformance.md](conformance.md).
