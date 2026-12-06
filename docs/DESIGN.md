# Design

```mermaid
flowchart LR
    HTTP[HTTP API] --> Accept[Accept event and jobs]
    Kafka[Optional Kafka ingress] --> Accept
    Accept --> DB[(PostgreSQL)]
    DB --> Worker[Workers]
    Worker --> Redis[(Redis quotas)]
    Worker --> Receiver[Customer receiver]
    Worker --> DB
    DB --> Admin[Admin and queue gauge]
    Admin --> Prometheus --> Adapter --> HPA[Worker HPA]
```

## Decisions

- Commit the event and fan-out in PostgreSQL so both survive together. A synchronous send couples acceptance to the receiver, and a separate queue needs an outbox bridge.
- Use SQL for queue and ingest, JPA for endpoint settings. Explicit SQL keeps lock scope, conflict handling, and database time visible where ORM operations would hide them.
- Claim with `SKIP LOCKED` and commit a fenced lease before sending. Holding a row lock through HTTP would tie up a transaction on receiver latency.
- Use Redis fixed one-second windows for a shared endpoint quota. Per-process counters would multiply the quota as workers scale.
- Acknowledge Kafka only after commit so a crash can redeliver safely. Auto-commit could skip a failed database write.
- Scale workers on due jobs per replica. Taking the maximum API gauge per release avoids counting the same queue once per API pod.

## Failure boundaries

- After an idempotency conflict, a new READ COMMITTED statement sees the winning event. The winning transaction selects the subscriptions once, and an enqueue failure rolls the event back.
- The lease token fences completion. Expiry records an abandoned attempt and permits recovery unless the attempt budget is spent. Quota denial or insufficient lease time defers without spending an attempt. A process pause, DNS lookup, or database stall can still outlast the lease, so deduplication belongs at the receiver.
- HTTP 2xx is final at headers. The client bounds headers, drops the response body, and disables redirects, cookies, decompression, and automatic retries. Production requires HTTPS and filters non-public addresses at connection resolution. Use egress rules where public addresses can route internally.
- Retries draw a uniform delay from half to all of the capped exponential delay. Redis errors defer jobs; bursts can cross window boundaries. Consecutive failures park work by disabling the endpoint. Success or explicit reenabling clears the streak. Endpoint versions protect edits from stale worker outcomes.
- Jobs use settings at claim time. Disabling parks unleased work, and deleting cancels it. Requests with a lease can still finish. Queue depth omits parked jobs, future retries, and live leases. Slow receivers can occupy workers at low depth.
- A malformed Kafka record or permanent write failure holds its partition at that offset. Other partitions assigned to the consumer can see delays. Kafka remains ingress. Consider SQS if queue churn still strains the database after tuning, retention, and isolation.
- Tenant keys bind identity to the principal. Browser admin uses a PBKDF2 password verifier and CSRF on replay. The demo uses private HTTP and in-memory receiver deduplication.
- Compose, Helm, and ECS run API and workers separately. Readiness checks PostgreSQL and Redis. Liveness is independent. ECS uses encrypted RDS storage, hostname-verified database TLS, Redis TLS, and Secrets Manager references. Terraform state holds references for API keys and the managed database password.
