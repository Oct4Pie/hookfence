# Webhook Relay

Webhook Relay accepts events through a tenant-scoped API and sends signed webhooks. Operators can inspect attempts and replay terminal deliveries from a browser.

A slow receiver shouldn't hold up the request that produced the event. Saving the event and its delivery jobs in one PostgreSQL transaction lets the API acknowledge it before any receiver is called. Retries reuse the delivery ID so receivers can deduplicate them. [Design](docs/DESIGN.md) · [Receiver contract](docs/API.md#verify-webhooks)

![Attempt history showing HTTP 500, a successful retry, and the replay button](docs/media/delivery-attempts.png)

## Quick start

With Docker Compose and Python 3:

```sh
scripts/run-demo.sh
```

The command publishes an event and prints its receipt, an admin URL, and the cleanup command. Sign in as `admin` with `local-admin-key`.

Run `scripts/test.sh` with Docker, JDK 21, Maven, Python 3, and Node.js. [API](docs/API.md) · [Deployment](docs/DEPLOY.md)

## Queue choice

PostgreSQL makes enqueue atomic with event acceptance and keeps attempts queryable in SQL. A separate broker isolates queue traffic but needs a bridge from the database commit. Kafka is available for ingress. [Design trade-offs](docs/DESIGN.md)

## Results

The 30-second local run accepted 199.88 events/sec and delivered all 6,000 events. Delivery latency was 34.74 ms p50, 380.76 ms p95, and 550.12 ms p99. [Workload and failure tests](docs/RESULTS.md)

## How it was built

Spring Boot runs the API and workers in separate processes. SQL handles leasing and retry state, and Redis shares endpoint quotas across workers. Integration tests run real services and kill a worker after the receiver records an effect.

## License

No license has been specified.
