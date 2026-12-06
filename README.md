# Webhook Relay

Webhook Relay gives application teams a tenant-scoped API for sending signed webhooks to customers. It queues deliveries in PostgreSQL, retries failed requests, and lets operators inspect or replay them from a browser.

![Admin attempt history showing an HTTP 500 followed by a successful retry and a replay button](docs/media/delivery-attempts.png)

## Run the demo

```sh
scripts/run-demo.sh
```

Requires Docker with Compose and Python 3. The command starts an isolated stack, publishes an event, and prints the delivery, the receiver receipt, and an admin URL. Use `admin` / `local-admin-key` to sign in. The command also prints how to remove the demo stack.

## Run the tests

```sh
scripts/test.sh
```

Requires JDK 21, Maven, Python 3, Node.js, and Docker. CI runs the same command. Testcontainers supplies PostgreSQL, Redis, Kafka, and the receiver.

## Architecture

A Spring Boot transaction writes the event and its delivery jobs together. Workers lease jobs with PostgreSQL `SKIP LOCKED`, share per-endpoint quotas in Redis, and sign each HTTP request. A retry keeps the same delivery ID so receivers can deduplicate side effects. [Design](docs/DESIGN.md) · [API and receiver examples](docs/API.md)

## Local results

A 30-second local run accepted **199.88 events/sec** and delivered all **6,000** events. End-to-end delivery latency was **34.74 ms p50**, **380.76 ms p95**, and **550.12 ms p99**. [Workload and measurements](docs/RESULTS.md)

## How this was built

AI coding agents built and reviewed this project. Verification includes integration tests against real services, a worker-kill test, a fresh-clone demo and test run, a dependency audit, and measured local load. [Review guide](docs/REVIEW_GUIDE.md) · [Deployment and follow-up](docs/NEXT_STEPS.md)
