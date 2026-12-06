# Results

December 5, 2026. Apple Silicon Mac17,7, 18 cores and 128 GiB RAM. ARM64 Docker VM with 18 vCPUs and about 62.7 GiB RAM. One API, four worker slots, PostgreSQL 16, Redis 7, one HTTP 200 receiver. Small JSON events, one endpoint per event, up to 48 publisher threads. Warm-up was 8 s at 50 events/sec. Each measured run lasted 30 s.

| Offered events/sec | Accepted events/sec | Accepted and delivered | Receiver duplicate requests | p50 | p95 | p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 99.99 | 3,000 | 0 | 41.31 ms | 100.59 ms | 130.03 ms |
| 200 | 199.88 | 6,000 | 0 | 34.74 ms | 380.76 ms | 550.12 ms |

Both runs had zero API errors and one successful attempt per job. Throughput divides accepted requests by the longer of the scheduled window and time to last acceptance. Latency runs from event creation in PostgreSQL to first receiver receipt, using nearest-rank percentiles. The shared host ran no concurrent builds or tests from this repo.

## Reproduce

Copy the demo's printed project name into `project`.

```sh
scripts/run-demo.sh
project=REPLACE_WITH_PRINTED_PROJECT
api="http://$(docker compose --project-name "$project" port api 8080)"
receiver="http://$(docker compose --project-name "$project" port receiver 8090)"
python3 scripts/load.py --api "$api" --receiver "$receiver" --rate 50 --seconds 8
python3 scripts/load.py --api "$api" --receiver "$receiver" --rate 100 --seconds 30
python3 scripts/load.py --api "$api" --receiver "$receiver" --rate 200 --seconds 30
docker compose --project-name "$project" exec -T postgres psql -U relay -d relay -Atc \
  "SELECT e.event_type,d.state,count(*),max(d.attempts) FROM delivery d JOIN event e ON d.event_id=e.id GROUP BY e.event_type,d.state"
docker compose --project-name "$project" down --volumes
```

## Failure tests

- 100 concurrent submissions with one key produced one event and one job.
- Three HTTP 500 responses exhausted the retry budget. Attempts stayed in their jitter bands and started at or after their scheduled retry times.
- Killing a worker after the receiver recorded its effect produced two requests with one delivery ID and one effect. The replacement recorded success.
- A database failure held the Kafka offset. Recovery advanced it, and a duplicate key reused the event. Compose delivered one Kafka event in one request. Integration tests cover LZ4 and Snappy.
- On kind, all 48 jobs succeeded without duplicate requests. Queue depth drove the worker count from one to five.
- The December 5 run passed 34 JUnit tests (5 unit, 6 queue, 23 end-to-end) with zero skips and failures, plus Python and Node signature checks. Line and branch coverage remain unmeasured.
- Local checks passed for Helm lint, Kubernetes schemas, actionlint, Terraform formatting, TFLint, Terraform validation, and a mocked RDS TLS plan with AWS provider 6.75.0.

AWS and VPS deployments, cloud failover, sustained throughput, and maximum capacity remain unmeasured.
