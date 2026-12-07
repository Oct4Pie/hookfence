# Hookfence

Hookfence queues signed webhooks in PostgreSQL. Receivers get a stable delivery ID across retries. The admin page shows attempts and can replay finished deliveries.

![Attempt history showing HTTP 500, a successful retry, and the replay button](docs/media/delivery-attempts.png)

## Quick start

Run the demo with Docker Compose and Python 3 installed.

```sh
scripts/run-demo.sh
```

Open the printed admin URL and sign in as `admin` with `local-admin-key`.

The [local benchmark](docs/RESULTS.md) delivered all 6,000 events from a 30-second run at 381 ms p95 latency.

[API](docs/API.md) · [Design](docs/DESIGN.md) · [Deployment](docs/DEPLOY.md) · [MIT](LICENSE)

I used AI coding tools. Run `scripts/test.sh` to check that a retry keeps the same delivery ID even if the worker crashes after sending.
