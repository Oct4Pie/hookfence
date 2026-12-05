# Design

Applications need to acknowledge an event quickly and deliver it even when a receiver or worker goes away. PostgreSQL is the source of truth for events, endpoint subscriptions, delivery state, and attempt history.

```mermaid
flowchart LR
    Client --> API[Spring Boot API and admin]
    Kafka[Optional Kafka topic] --> Ingest[Kafka listener]
    API --> Accept[Transactional event acceptance]
    Ingest --> Accept
    Accept --> DB[(PostgreSQL events and delivery jobs)]
    DB --> Worker[Delivery workers]
    Worker --> Redis[(Redis endpoint quotas)]
    Worker --> Receiver[Customer receiver]
    Worker --> DB
    DB --> API
    API --> Prometheus --> Adapter[Custom metrics adapter] --> HPA[Worker HPA]
```

## Acceptance and isolation

Tenant identity comes from a Spring Security principal, never from a caller-selected tenant on the HTTP path. A tenant-scoped unique index and `INSERT … ON CONFLICT DO NOTHING` make concurrent submissions converge. The winning transaction inserts the event and snapshots subscriptions into jobs. Later duplicates return the stored result even if their payload differs. The Kafka topic is a trusted ingestion boundary with its own producer access controls. Its listener acknowledges only after the same transactional service returns successfully. Redelivery between commit and acknowledgment is safe by idempotency key.

## Delivery contract

Workers claim due rows using `FOR UPDATE SKIP LOCKED`, commit a lease with a random fencing token, then perform HTTP outside the transaction. Finalizing a result requires that same token. On expiry a replacement can claim the row, record the abandoned attempt, and resume. A deadline shorter than the lease reduces overlapping sends. A crash after the receiver commits its side effect and before the worker commits its outcome is indistinguishable from an unreceived request. Receivers must atomically deduplicate the stable delivery ID with the side effect. Delivery is at least once while policy permits, with no ordering guarantee. A manual replay creates a new delivery ID and can trigger the effect again.

Workers sign `timestamp.delivery-id.raw-body` with HMAC-SHA256. The request carries a fresh timestamp on each attempt. Only 2xx responses succeed. Failures use capped exponential backoff with jitter. Repeated endpoint failures disable the endpoint, and its queued work stays parked until an operator reenables it. A Redis quota is shared across worker instances. PostgreSQL governs leases and retry timestamps so worker clocks do not decide job ownership.

## Alternatives and growth

Sending synchronously couples publisher latency and availability to every receiver. A broker as the delivery queue would add a cross-system acceptance problem and require separate storage for leases, delayed retries, history, filtering, and replay. Keep delivery in PostgreSQL until queue churn and database contention threaten the application despite query tuning, retention, and workload isolation. Kafka is useful when independent consumers need a retained event stream. SQS is useful when managed queue scaling and operational isolation outweigh SQL visibility and transactional enqueue. Both still require receiver deduplication and a strategy for bridging the database commit to the broker.
