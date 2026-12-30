# Configuration

Properties of the `tmf688.*` namespace. Any of them can be set as an environment variable following Spring Boot's
relaxed binding (`TMF688_STORAGE_TYPE`, `TMF688_IDEMPOTENCY_TTL`, ...). Kafka client settings use `spring.kafka.*`.

| Property | Default | Notes |
|---|---|---|
| `connect.url` | `http://localhost:8083` | Kafka Connect REST |
| `connect.username` / `password` | — | basic auth for the Connect REST API |
| `connect.flavour` | `aiven` | `confluent` also needs `connect.worker-bootstrap-servers` and a licence. Only its generated configuration is tested, not delivery |
| `connect.tasks-max` | `1` | `1` keeps per-key ordering |
| `connect.max-retries` / `retry-backoff-ms` | `10` / `3000` | HTTP delivery retries |
| `connect.extra-config.*` | — | merged into every hub connector (auth headers, TLS, timeouts) |
| `topics.partitions` / `replication-factor` | `3` / `1` | for new TMF topics |
| `topics.delete-kafka-topic` | `false` | `DELETE /topic` only tombstones the metadata by default; `true` also deletes the events, or answers 503 if Kafka does not confirm it |
| `topics.notification-topic` | `tmf688.registry.notifications` | topic notifications for `/hub` listeners, created at startup |
| `callback.allow-http` / `block-private-networks` / `allowed-hosts` | `false` / `true` / `[]` | SSRF guard |
| `events.retrieve-scan-depth` | `2000` | records scanned per partition by `GET /event` |
| `events.max-concurrent-reads` | `8` | further `GET /event` requests get a 503 |
| `api.public-base-url` | `http://localhost:8080` | base of every `href` |
| `api.max-request-size` | `1MB` | larger bodies get a 413 |
| `ui.enabled` | `false` | [web console](../user-manual/web-console.md) at `/ui/` (`TMF688_UI_ENABLED`) |
| `ui.oidc.client-id` / `scope` / `extra-origins` | — / `openid profile` / `[]` | console sign-in, see [Configuring sign-in](../user-manual/web-console.md#configuring-sign-in) |
| `tenancy.*` | disabled | see [Multi-tenancy](../user-manual/multi-tenancy.md) |
| `storage.type` | `kafka` | `postgres` keeps topics, hubs and idempotency records in a database, see [Storage](storage.md) |
| `storage.postgres.url` / `username` / `password` | — | required with `postgres` |
| `storage.postgres.max-pool-size` / `connection-timeout` | `10` / `5s` | |
| `storage.postgres.initialize-schema` | `true` | create missing tables at startup |
| `storage.postgres.reconcile-interval` / `pending-timeout` | `30s` / `2m` | hub repair loop |
| `idempotency.enabled` | `true` | `false` ignores the `Idempotency-Key` header |
| `idempotency.ttl` / `claim-timeout` | `24h` / `2m` | how long keys are kept, and how long a running request blocks one |
| `idempotency.topic` / `max-entries` | `tmf688.registry.idempotency` / `100000` | Kafka storage only |

Authentication properties are listed under [Authentication](../user-manual/authentication.md).

## Connect worker requirements

- `plugin.path` contains the HTTP sink connector and `tmf688-connect-smt-*.jar`.
- `connector.client.config.override.policy=All` (hubs set `consumer.override.auto.offset.reset=latest`, so a new subscriber only receives events published after it subscribed).
- Egress from the workers to listener callbacks. Restrict it with network policies: the adapter's `CallbackValidator` is only a first line of defence.
