# API

Send `X-API-Key`. Tenant keys can access their own resources. Admin keys can select a tenant and list deliveries across tenants.

- `POST /events` takes `eventType` and JSON `payload`. Send `Idempotency-Key`. A repeated key returns the first committed event and its original job count, even if the payload changes.
- `POST /endpoints` takes `url` and `subscriptions`. It defaults to `enabled: true` and `ratePerSecond: 10`. Rates may range from 1 to 10,000. The response includes the signing secret once.
- `GET /endpoints` lists targets. `GET`, `PUT`, and `DELETE /endpoints/{id}` read, replace, and delete one. Include the rate when replacing an endpoint.
- `GET /deliveries` filters by `state`, `endpointId`, `eventId`, or `tenant` and pages by `limit` and `offset`.
- `GET /deliveries/{id}/attempts` returns outcomes, HTTP codes, and retry times. `POST /deliveries/{id}/replay` queues a terminal delivery if its endpoint still exists.

A 400 response includes a `detail` naming the invalid field or body and the problem. JSON bodies are capped at 1 MiB, including chunked requests. Payloads preserve decimal precision and must fit PostgreSQL JSONB. See `/v3/api-docs` for the generated schema.

## Verify webhooks

Signatures use the UTF-8 secret and HMAC-SHA256 over `timestamp.delivery-id.` followed by the raw body. Read the Unix seconds from `Webhook-Timestamp`, the ID from `Webhook-Id`, and the lowercase hex digest after `v1=` in `Webhook-Signature`. Verify before parsing and reject timestamps outside five minutes. [Python](../examples/verify.py) · [Node](../examples/verify.mjs)

Store the delivery ID under a unique constraint in the side-effect transaction. Return 2xx for a retry of a committed effect. External effects need downstream idempotency or an outbox. Delivery is at least once while retries remain, with no ordering guarantee. Replay uses a new ID and may repeat the effect.

## Kafka ingress

Subscribe an endpoint to `invoice.paid` to receive this example. Kafka and HTTP share tenant idempotency keys. Restrict topic writes to trusted producers through broker ACLs.

```sh
RELAY_KAFKA_ENABLED=true docker compose --profile kafka up --build --wait
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --create --if-not-exists --topic relay.events \
  --partitions 1 --replication-factor 1
printf '%s\n' '{"tenant":"demo","idempotencyKey":"kafka-demo-1","eventType":"invoice.paid","payload":{"invoice":123}}' |
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka:9092 --topic relay.events
```

## Configuration and metrics

Connection settings, API keys, worker count, backoff, and other defaults are in [application.yml](../src/main/resources/application.yml). `RELAY_ALLOW_PRIVATE_HTTP` is for local receivers.

With Compose, scrape `/actuator/prometheus` on API port 8081 and worker port 8082. With the demo, use `docker compose --project-name PROJECT port api 8081` and repeat for `worker`. Queue depth counts claimable jobs. The latency histogram ends at committed success. Divide the rate of successful attempts by the rate of all attempts for the success ratio. Retries have their own counter, and logs carry the event and delivery IDs.
