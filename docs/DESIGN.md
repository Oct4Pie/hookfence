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

A tenant API key fixes tenant identity through the Spring Security principal. The admin API key can explicitly choose a tenant. The browser admin uses Basic auth with a PBKDF2 verifier and protects replay with CSRF. A tenant-scoped unique index and `INSERT … ON CONFLICT DO NOTHING` make concurrent submissions converge. The winning transaction inserts the event and snapshots subscriptions into jobs. Later duplicates return the stored result even if their payload differs. HTTP JSON bodies are capped at 1 MiB. Both ingestion paths parse JSON decimals exactly before the PostgreSQL JSONB write. The Kafka topic is a trusted ingestion boundary with its own producer access controls. Its listener acknowledges only after the same transactional service returns successfully. Redelivery between commit and acknowledgment is safe by idempotency key.

## Delivery contract

Workers claim due rows using `FOR UPDATE SKIP LOCKED`, commit a lease with a random fencing token, then perform HTTP outside the transaction. Finalizing a result requires that same token. On expiry a replacement can claim the row, record the abandoned attempt, and resume. A deadline shorter than the lease reduces overlapping sends. A crash after the receiver commits its side effect and before the worker commits its outcome is indistinguishable from an unreceived request. Receivers must atomically deduplicate the stable delivery ID with the side effect. Delivery is at least once while policy permits, with no ordering guarantee. A manual replay creates a new delivery ID and can trigger the effect again.

Workers sign `timestamp.delivery-id.raw-body` with HMAC-SHA256. The request carries a fresh timestamp on each attempt. Only 2xx responses succeed. Failures use capped exponential backoff with jitter. Repeated endpoint failures disable the endpoint, and its queued work stays parked until an operator reenables it. A Redis quota is shared across worker instances. PostgreSQL governs leases and retry timestamps so worker clocks do not decide job ownership.

## Alternatives and growth

Sending synchronously couples publisher latency and availability to every receiver. A broker as the delivery queue would add a cross-system acceptance problem and require separate storage for leases, delayed retries, history, filtering, and replay. Keep delivery in PostgreSQL until queue churn and database contention threaten the application despite query tuning, retention, and workload isolation. Kafka is useful when independent consumers need a retained event stream. SQS is useful when managed queue scaling and operational isolation outweigh SQL visibility and transactional enqueue. Both still require receiver deduplication and a strategy for bridging the database commit to the broker.

## Transaction and concurrency details

Spring Data JPA manages endpoints and their subscription collections. The queue and ingest paths use Spring's JdbcClient through the same data source and transaction manager. SQL keeps conflict handling, lock scope, and database time visible.

- The losing event insert waits for the winner to commit or abort. A subsequent READ COMMITTED statement sees the winner's result. A failure writing the initial jobs rolls the event back. Both HTTP and Kafka call the same proxied acceptance method.
- Claim locks only the delivery row and commits the lease, token, expiry, and attempt reservation together. Quota denial defers the job and removes the reservation. An expired reservation is recorded as `LEASE_EXPIRED` because the receiver may have seen it. A sweeper dead-letters expired jobs whose attempt budget is exhausted and cancels jobs for deleted endpoints.
- Before starting HTTP, a worker checks that its token has enough lease time remaining for the configured deadline. Completion also requires the token and an unexpired lease. If the remaining time is too short, the worker defers the job by one poll interval and restores the attempt budget while it still holds the lease. A process pause can still outlast these checks, which is why the receiver needs its own deduplication.
- A 2xx status is sufficient for success when headers arrive. The HTTP client bounds response headers, disables content decompression, and aborts the receiver response body. Redis limits are one-second fixed windows using the Redis server clock. Bursts can straddle windows. Redis failure defers jobs without sending HTTP.
- Backoff caps the initial delay doubled once per previous attempt at the configured maximum. The worker picks an integer millisecond delay uniformly between half the cap and the full cap. Attempt history stores the scheduled retry timestamp.
- Endpoint health is updated in completion order. A success or explicit reenabling clears the failure streak. The endpoint version prevents an in-flight result for an old configuration from disabling a newly edited endpoint. Leases already acquired when an endpoint is disabled can still finish. An endpoint update affects jobs claimed after that change, including retries and replays.

## Deployment boundaries

Compose, Helm, and ECS run the API and workers as separate processes. In Kubernetes, Prometheus scrapes each replica through headless management services. The adapter exposes the maximum API gauge per namespace and Helm release because every API replica reads the same queue. The HPA targets a number of due jobs per worker replica. This signal excludes parked jobs, scheduled retries, and in-flight leases. Slow requests can keep workers busy even at low queue depth.

Production mode uses HTTPS and filters non-public literal and DNS addresses at connection resolution. The client disables redirects, cookies, and automatic HTTP retries. Pair the application check with deployment egress rules appropriate to the network. The local receiver uses private HTTP and an in-memory deduplication set.

Kafka is ingress only. Auto-commit is disabled. The listener acknowledges on the consumer thread after the acceptance proxy returns from the transaction. PostgreSQL's unique index handles redelivery if the broker misses that acknowledgment. A malformed message or permanent write failure holds that partition at the failed offset. Other partitions assigned to the same consumer can see delay while it retries.

Terraform sets up an HTTPS load balancer, Fargate, encrypted RDS storage, hostname-verified RDS connections via the AWS CA bundle in the image, TLS connections to Redis, and references to Secrets Manager. API and database secret values stay out of Terraform state. The initial AWS design uses one NAT gateway, the RDS-managed master user, and fixed worker counts. The Helm deployment carries the Prometheus integration.
