# Storage

Events are always in Kafka, and delivery is always done by Kafka Connect. `tmf688.storage.type` decides where the
adapter keeps its own state.

| State | `kafka` (default) | `postgres` |
|---|---|---|
| Topic metadata | compacted topic `tmf688.registry.topic` | table `tmf688_topic` |
| Hubs | the connector configs themselves | table `tmf688_hub`, connectors derived from it |
| Topic notifications | topic `tmf688.registry.notifications` | the same Kafka topic |
| Idempotency records | compacted topic `tmf688.registry.idempotency` | table `tmf688_idempotency` |
| Unique topic names across instances | not guaranteed | guaranteed |
| One execution per idempotency key across instances | not guaranteed | guaranteed |
| Extra component to run | none | PostgreSQL |

!!! danger "Choose before the first use"
    There is no migration between storage types. After a switch, existing topics and hubs are no longer visible, while
    old connectors keep delivering until you delete them through Kafka Connect.

## PostgreSQL

```bash
TMF688_STORAGE_TYPE=postgres
TMF688_POSTGRES_URL=jdbc:postgresql://db:5432/tmf688
TMF688_POSTGRES_USERNAME=tmf688
TMF688_POSTGRES_PASSWORD=...
```

Missing tables are created at startup, which needs the `CREATE` privilege on the schema. To manage the schema yourself,
apply `tmf688-adapter/src/main/resources/tmf688-postgres.sql` and set
`tmf688.storage.postgres.initialize-schema=false`. No migration tool is used: check the release notes when upgrading.

Every request reads the database, so it is as critical as Kafka: when it is down, requests answer 503 and the readiness
probe fails. Delivery to listeners is not affected.

### Hubs and Kafka Connect

No transaction spans the database and Connect, so the adapter records its intent first and repairs afterwards:

| State | Meaning | Visible in the API |
|---|---|---|
| `PENDING` | being created | no |
| `ACTIVE` | connector accepted | yes |
| `DELETING` | deletion requested, connector not gone yet | yes |
| `FAILED` | creation failed, to be cleaned up | no |

- A hub exists only if the creation answered 201.
- A deletion that answered 503 is still carried out later.
- Every `reconcile-interval` (30 s) the adapter finishes interrupted operations and **recreates missing connectors** of
  active hubs, from the current configuration and after checking the callback again. Delete hubs through the API:
  removing a connector directly only removes it for a moment. A recreated connector resumes from its committed offsets.
- Connectors that have no row are left alone.

The table holds the TMF attributes of a hub, including the callback URL (which may carry a token), but not the
connector settings: credentials from `connect.extra-config` stay out of the database. Protect it accordingly.

## Kafka

The adapter reads both compacted topics from the beginning at startup and keeps them in memory. No consumer group or
database is involved. The idempotency topic is configured with `compact,delete` and a retention equal to the TTL.
