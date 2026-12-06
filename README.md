# Webhook Relay

Webhook Relay accepts tenant events, commits the event and its delivery jobs in PostgreSQL, and sends signed webhooks in background workers. Jobs survive crashes. Duplicate submissions reuse the original event, and retries reuse the same delivery ID so receivers can deduplicate side effects.

## Run locally

With Docker and Compose installed, start the API, workers, Postgres, Redis, and a local receiver.

```sh
docker compose up --build --wait
```

Run `scripts/demo.sh` to create a subscription, send an event, and print the completed delivery and receiver receipt. Open [the admin page](http://localhost:8080/admin) with username `admin` and password `local-admin-key`. Select a delivery to see its attempts and replay it. Use `local-tenant-key` for authorization in [Swagger UI](http://localhost:8080/swagger-ui/index.html). The [OpenAPI JSON](http://localhost:8080/v3/api-docs) is generated from the controllers.

PostgreSQL has a named Docker volume that survives `docker compose down`. The receiver fixture stores its deduplication state in memory and starts empty on restart.

## API

Use the `X-API-Key` header. An event's optional tenant must agree with the tenant key. Admin API clients can specify a tenant and can list deliveries across all tenants.

| Method and path | Behavior |
| --- | --- |
| `POST /events` | Accept `eventType` and JSON `payload`. The `Idempotency-Key` header is required |
| `POST /endpoints` | Create a target with `url`, `enabled`, `ratePerSecond` and `subscriptions`. Returns the signing secret once |
| `GET /endpoints`, `GET /endpoints/{id}` | Read endpoints |
| `PUT /endpoints/{id}`, `DELETE /endpoints/{id}` | Replace endpoint settings or delete the endpoint |
| `GET /deliveries` | Filter by `state`, `endpointId`, `eventId` and `tenant`. Page with `limit` and `offset` |
| `GET /deliveries/{id}/attempts` | List attempt outcomes, HTTP codes, and scheduled retries |
| `POST /deliveries/{id}/replay` | Create a new job for a terminal delivery whose endpoint still exists |

Idempotency keys are unique per tenant. Reusing one returns the first committed event and its original job count. A job uses the endpoint configuration at claim time. Disabled endpoints park jobs until reenabled. Deletion cancels outstanding work, though already leased requests can finish.

## Verify webhooks at the receiver

The body contains the event ID, tenant, type, payload, and creation time. `Webhook-Id` identifies the delivery. `Webhook-Timestamp` is Unix time in seconds, and `Webhook-Signature` has the form `v1=<lowercase hex HMAC-SHA256>`. The signed bytes are the UTF-8 string `timestamp.delivery-id.` followed by the raw HTTP body. Use the signing secret as a UTF-8 string.

- These examples verify the raw body before JSON parsing and reject timestamps outside a five-minute window. [Python](examples/verify.py), [Node](examples/verify.mjs)
- Store the delivery ID under a unique constraint in the same transaction as the side effect. If the ID already exists and its effect committed, return 2xx. External side effects need downstream idempotency or a receiver outbox.
- The delivery contract is at least once while retry policy permits. Jobs can arrive out of order. A manual replay gets a new delivery ID and can trigger the side effect again.

## Optional Kafka ingest

Create an `invoice.paid` endpoint subscription if you want a delivery from the sample event. The Kafka topic uses the same tenant and idempotency-key namespace as HTTP.

```sh
RELAY_KAFKA_ENABLED=true docker compose --profile kafka up --build --wait
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --create --if-not-exists --topic relay.events \
  --partitions 1 --replication-factor 1
printf '%s\n' '{"tenant":"demo","idempotencyKey":"kafka-demo-1","eventType":"invoice.paid","payload":{"invoice":123}}' |
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka:9092 --topic relay.events
```

Give trusted producers write access to the topic and the relay consumer read access through broker ACLs. An invalid record remains unacknowledged and blocks its partition until an operator intervenes.

## Configure and inspect

| Variables | Effect |
| --- | --- |
| `DB_URL`, `DB_USER`, `DB_PASSWORD`, `REDIS_URL` | Service connections |
| `RELAY_TENANT_KEYS`, `RELAY_ADMIN_KEY` | Comma-separated `tenant=key` pairs and the admin API key and browser password |
| `RELAY_API_ENABLED`, `RELAY_WORKERS` | API switch and worker slots per process |
| `RELAY_TIMEOUT`, `RELAY_LEASE`, `RELAY_POLL_MS` | Defaults are 5s, 30s, and 100ms |
| `RELAY_INITIAL_BACKOFF`, `RELAY_MAX_BACKOFF`, `RELAY_MAX_ATTEMPTS`, `RELAY_DISABLE_AFTER` | Defaults are 1s, 1h, 8 attempts, and 10 consecutive failures |
| `RELAY_ALLOW_PRIVATE_HTTP` | Enables private and plain HTTP destinations for local testing. Defaults to false |
| `RELAY_KAFKA_ENABLED`, `KAFKA_BOOTSTRAP`, `KAFKA_GROUP`, `RELAY_KAFKA_TOPIC` | Listener, broker, group, and topic |
| `SERVER_PORT`, `MANAGEMENT_PORT` | API and management ports, default 8080 and 8081 inside the container |

Scrape [API metrics](http://localhost:8081/actuator/prometheus) and [worker metrics](http://localhost:8082/actuator/prometheus) in Compose. `relay_queue_depth` counts claimable jobs. The histogram `relay_delivery_latency_seconds` measures time to committed success. Divide the rate of `relay_delivery_attempts_total{outcome="SUCCESS"}` by the rate of all its outcomes for the attempt success rate. `relay_delivery_retries_total` counts attempted retries. JSON logs include event and delivery IDs.

## Build and verify

Run the same application verification command as CI from a fresh clone.

```sh
scripts/test.sh
```

Install JDK 21, Maven, Python 3, Node.js, and a running Docker engine. The script builds the app, runs Checkstyle and the Java suites, and checks both receiver signature examples. Testcontainers starts and removes its own PostgreSQL, Redis, Kafka, receiver, and worker containers. The suite uses local defaults for ports and configuration.

Run `scripts/kind-smoke.sh` for the Kubernetes smoke test or `python3 scripts/load.py --rate 100 --seconds 30` against a running Compose stack for a load sample. See the [design](docs/DESIGN.md), [test coverage and review guide](docs/REVIEW_GUIDE.md), [local measurements](docs/RESULTS.md), and [deployment commands](docs/NEXT_STEPS.md).
