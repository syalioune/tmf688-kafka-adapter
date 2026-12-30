# TMF688 Event Management adapter over Kafka

A TM Forum TMF688 (v4) Event Management API on top of Apache Kafka, with webhook delivery through Kafka Connect HTTP sink connectors.

> **Status:** pre-1.0. Authentication is **off by default** outside the demo stack: read [SECURITY.md](SECURITY.md) and
> [docs/operations.md](docs/operations.md) before deploying it. This project is not affiliated with or certified by
> TM Forum, see [docs/conformance.md](docs/conformance.md).

- **Publish:** `POST /topic/{id}/event` writes the TMF Event to Kafka. Filterable attributes are copied to record headers.
- **Subscribe:** `POST /topic/{id}/hub` creates **one HTTP sink connector per hub**. The connector POSTs each matching Event to the callback.
- **Filter:** the hub `query` (`eventType=A,B&domain!=X`) is translated into Kafka Connect `Filter` SMTs, each paired with the `HeaderValueMatches` predicate shipped in this repo. Non-matching events never reach the HTTP call.
- **Listen to topic changes:** `POST /hub` receives `TopicCreateEvent` and `TopicDeleteEvent`.
- **Conform:** checked against the TMF688B v4.0.0 profile on every build, see [docs/conformance.md](docs/conformance.md).
- **Browse:** an optional web console at `/ui/` (`tmf688.ui.enabled=true`, on in the demo stack).
- **Retry safely:** optional `Idempotency-Key` header on every `POST`.
- **Store state** (topics, hubs, idempotency records) in Kafka (default) or PostgreSQL.

The documentation site is built from [`docs/`](docs/index.md) with MkDocs.

## Stack

- Java 25
- Spring Boot 4.1 (Spring Framework 7, Jackson 3, Spring Kafka 4)
- Apache Kafka 4.1 (KRaft) and Kafka Connect
- HTTP sink connector, one of:
  - Aiven (Apache-2.0, default)
  - Confluent (`tmf688.connect.flavour=confluent`), not tested end to end
- PostgreSQL (optional, used by the demo stack)

## Layout

```
tmf688-connect-smt/   Kafka Connect predicate (HeaderValueMatches), compiled for Java 17 workers
tmf688-adapter/       Spring Boot application
  api/                REST controllers, TMF630 errors
  ui/                 Web console serving (files in resources/ui)
  registry/           Topic metadata stores (Kafka, PostgreSQL) + TopicService
  event/              EventPublisher (headers, CloudEvents), EventReader (bounded tail read)
  hub/                HubService, hub stores and repair loop, CallbackValidator (SSRF guard)
  idempotency/        Idempotency-Key handling and its stores
  storage/            Compacted topic reader/writer, PostgreSQL setup
  connect/            Connect REST client, HTTP sink config factories (Aiven / Confluent)
  domain/             Filter grammar, parser and matcher
deploy/               docker-compose: Kafka, Connect, adapter, Keycloak, PostgreSQL, echo listener
collections/          Bruno and Postman requests
```

## Quick start

```bash
docker compose -f deploy/docker-compose.yml up -d --build
deploy/smoke-test.sh
```

The demo stack has authentication on (Keycloak) and stores its state in PostgreSQL. To leave either out, add:

- `-f deploy/docker-compose.no-auth.yml`, and run the test with `AUTH=false deploy/smoke-test.sh`
- `-f deploy/docker-compose.kafka-storage.yml`

Then follow [Getting started](docs/user-manual/getting-started.md).

## Documentation

**User manual**

1. [Getting started](docs/user-manual/getting-started.md)
2. [Web console](docs/user-manual/web-console.md)
3. [Bruno and Postman](docs/user-manual/api-collections.md)
4. [Topics and events](docs/user-manual/topics-and-events.md)
5. [Subscriptions and filters](docs/user-manual/subscriptions.md)
6. [Idempotent writes](docs/user-manual/idempotency.md)
7. [Authentication](docs/user-manual/authentication.md)
8. [Multi-tenancy](docs/user-manual/multi-tenancy.md)

**Specifications**

- [API](docs/specs/api.md)
- [Storage](docs/specs/storage.md)
- [Configuration](docs/specs/configuration.md)
- [Conformance](docs/conformance.md)

**Design and operation**

- [Architecture](docs/implementation-plan.md)
- [Operations](docs/operations.md)
- [Security policy](SECURITY.md)

Preview the site locally:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r docs/requirements.txt
mkdocs serve
```

## Monitoring

```bash
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.monitoring.yml up -d --build
```

- Grafana <http://localhost:3000>, folder `TMF688`: **Adapter** and **Hubs and delivery** dashboards.
- Prometheus <http://localhost:9090/alerts>: rules from [deploy/monitoring/alerts.yml](deploy/monitoring/alerts.yml).
  No Alertmanager is included, so alerts are shown but not sent anywhere.

Without authentication:

```bash
docker compose \
  -f deploy/docker-compose.yml \
  -f deploy/docker-compose.no-auth.yml \
  -f deploy/docker-compose.monitoring.yml \
  -f deploy/docker-compose.monitoring-no-auth.yml \
  up -d --build
```

## Build and test

Requires JDK 25.

```bash
./mvnw verify            # unit tests, then integration tests (Testcontainers, needs Docker)
./mvnw verify -DskipITs  # unit tests only
deploy/smoke-test.sh     # end-to-end test against the running compose stack (needs curl and jq)
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and the [code of conduct](CODE_OF_CONDUCT.md).

## License

[Apache-2.0](LICENSE). The Aiven and Confluent HTTP sink connectors are separate products with their own licenses.
