# Roadmap

- Measure sustained throughput, overnight backlog drain, and a day-long receiver outage beside a healthy subscription. Use `scripts/load.py` and the demo receiver's `?status=500` route. Test Redis outage recovery, too.
- Measure VPS and AWS delivery latency, cost, and failover before setting service targets. The AWS reference uses one NAT gateway, single-AZ RDS, the RDS-managed master role, and fixed worker counts.
- Add payload and attempt retention, per-tenant publish quotas, encryption and rotation for signing secrets, separate Flyway and runtime roles, scoped task egress, and ECS scraping and alerts. Track oldest due age and parked jobs.
- Write a Kafka poison-record procedure, including who can advance a group offset and how to record the discarded message.
- Patch Spring Framework. The recorded dependency audit found three advisories in 6.2.19 covering escaped field errors, SSE view fragments, and XSLT views. The API returns JSON and the admin uses two explicit Thymeleaf templates. Upgrade to a patched Boot 4 stack or apply a licensed 6.2 patch. Rerun `scripts/audit-dependencies.sh`, `scripts/test.sh`, and `actionlint`, and check OpenAPI and browser replay. [Escaped errors](https://spring.io/security/cve-2026-59281/) · [SSE fragments](https://spring.io/security/cve-2026-47890/) · [XSLT views](https://spring.io/security/cve-2026-47884/)
