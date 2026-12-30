# Getting started

You need Docker with Compose, `curl` and `jq`.

## Run the stack

```bash
docker compose -f deploy/docker-compose.yml up -d --build
```

This starts:

- the adapter on <http://localhost:8080>, with [authentication](authentication.md) on
- Keycloak, the identity provider
- PostgreSQL, which holds the adapter's [state](../specs/storage.md)
- Kafka and Kafka Connect
- an echo listener that logs what it receives
- tools to [look inside](#looking-inside)

Ports are bound to localhost only. The stack is a demo: fixed passwords, plain HTTP, and all data is lost when its
containers are removed.

The [web console](web-console.md) is at <http://localhost:8080/ui/>: sign in as `console-admin` / `console-admin`.
The steps below do the same with `curl`.
[Bruno and Postman collections](api-collections.md) are available too.

### Variants

Add one or more files after `deploy/docker-compose.yml`, each with its own `-f`:

| File | Effect |
|---|---|
| `deploy/docker-compose.no-auth.yml` | no authentication, no Keycloak |
| `deploy/docker-compose.kafka-storage.yml` | state in Kafka, no PostgreSQL |
| `deploy/docker-compose.monitoring.yml` | adds Prometheus and Grafana |
| `deploy/docker-compose.monitoring-no-auth.yml` | needed when monitoring is combined with `no-auth` |

For example, the smallest stack:

```bash
docker compose \
  -f deploy/docker-compose.yml \
  -f deploy/docker-compose.no-auth.yml \
  -f deploy/docker-compose.kafka-storage.yml \
  up -d --build
```

Run `docker compose -f deploy/docker-compose.yml down -v` before changing the storage type: there is no migration.

These are the defaults of the demo stack. The adapter on its own starts with authentication off and Kafka storage: see
[Configuration](../specs/configuration.md).

## Looking inside

| Tool | URL | Shows | Started by |
|---|---|---|---|
| [Web console](web-console.md) | <http://localhost:8080/ui/> | topics, events, subscriptions | default |
| Swagger UI | <http://localhost:8080/swagger-ui.html> | the API | default |
| [Kafbat UI](https://ui.docs.kafbat.io/) | <http://localhost:8081> | Kafka topics (registry and dead letter topics included), messages and headers, consumer lag, hub connectors | default |
| pgweb | <http://localhost:8082> | the adapter's tables | default |
| Keycloak | <http://localhost:8180> (`admin` / `admin`) | users, clients, roles | default |
| Grafana, Prometheus | <http://localhost:3000>, <http://localhost:9090> | metrics and alerts | `docker-compose.monitoring.yml` |

Kafbat UI and pgweb have no login and can change or delete everything, even with authentication on the adapter. They are
for this demo stack only. Delete hubs and topics through the API: changes made behind the adapter's back may be undone
or leave it inconsistent.

## First event

```bash
API=http://localhost:8080/tmf-api/event/v4

# 0. Get an access token (valid for 15 minutes; run this again after a 401)
TOKEN=$(curl -s http://localhost:8180/realms/tmf688/protocol/openid-connect/token \
  -d grant_type=client_credentials -d client_id=tmf688-admin -d client_secret=tmf688-admin-secret | jq -r .access_token)
AUTHZ="Authorization: Bearer $TOKEN"

# 1. Create a topic
TOPIC=$(curl -s -H "$AUTHZ" -X POST $API/topic -H 'Content-Type: application/json' \
  -d '{"name":"ProductInventory"}' | jq -r .id)

# 2. Subscribe the echo listener to create and delete events only
curl -s -H "$AUTHZ" -X POST $API/topic/$TOPIC/hub -H 'Content-Type: application/json' \
  -d '{"callback":"http://listener:8080/listener","query":"eventType=ProductCreateEvent,ProductDeleteEvent"}' | jq

# 3. Publish: the first event is delivered, the second is filtered out
curl -s -H "$AUTHZ" -X POST $API/topic/$TOPIC/event -H 'Content-Type: application/json' -d '{
  "eventType":"ProductCreateEvent","domain":"Commercial","priority":"1",
  "event":{"product":{"id":"P-42","name":"Fibre 1G"}}}' | jq
curl -s -H "$AUTHZ" -X POST $API/topic/$TOPIC/event -H 'Content-Type: application/json' -d '{
  "eventType":"ProductAttributeValueChangeEvent","event":{"product":{"id":"P-42"}}}' | jq

docker compose -f deploy/docker-compose.yml logs -f listener   # shows only the ProductCreateEvent
```

A new hub only receives events published after it started consuming. Wait until `GET /topic/{id}/hub/{hubId}` reports
`RUNNING` before publishing.

## Clean up

```bash
docker compose -f deploy/docker-compose.yml down -v
```

`deploy/smoke-test.sh` runs the whole scenario automatically against a running stack (`AUTH=false deploy/smoke-test.sh`
without authentication).
