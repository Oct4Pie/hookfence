# Local results

Measured on December 5, 2026 on Apple Silicon Mac17,7 with 18 CPU cores and 128 GiB RAM. Docker ran through Colima on ARM64 with 18 vCPUs and approximately 62.7 GiB assigned memory.

## Publish and delivery latency

The isolated Compose stack used one API process, one worker process with four worker slots, PostgreSQL 16, Redis 7, and a Python receiver returning HTTP 200. Each request sent a small JSON payload to one subscribed endpoint across the local Docker network. The open-loop publisher used up to 48 client threads and ran an 8-second warm-up at 50 events/sec, followed by two 30-second workloads. Publish throughput is successful API responses divided by the scheduled window or the time to the last successful response, whichever is longer. Delivery latency is PostgreSQL event creation to the receiver's first recorded receipt for each delivery ID. Percentiles use nearest rank.

| Offered events/sec | Accepted events/sec | Accepted and delivered | Receiver duplicate requests | p50 | p95 | p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 100.00 | 3,000 | 0 | 46.65 ms | 95.12 ms | 101.59 ms |
| 200 | 199.98 | 6,000 | 0 | 27.04 ms | 91.71 ms | 115.86 ms |

Both runs had zero API errors. PostgreSQL recorded every benchmark job as `SUCCEEDED` with one attempt. The lower median at the higher rate occurred during these two samples. A separate run overlapping test and build activity reached 7.56 s p99 at 100 offered events/sec. The cause of that tail remains unmeasured.

To reproduce with an isolated Compose project, run from the repository root.

```sh
export RELAY_API_PORT=28080 RELAY_METRICS_PORT=28081 RELAY_WORKER_METRICS_PORT=28082 RELAY_RECEIVER_PORT=28090
docker compose -p webhook-relay-bench up --build --wait
python3 scripts/load.py --api http://127.0.0.1:28080 --receiver http://127.0.0.1:28090 --rate 50 --seconds 8
python3 scripts/load.py --api http://127.0.0.1:28080 --receiver http://127.0.0.1:28090 --rate 100 --seconds 30
python3 scripts/load.py --api http://127.0.0.1:28080 --receiver http://127.0.0.1:28090 --rate 200 --seconds 30
docker compose -p webhook-relay-bench exec -T postgres psql -U relay -d relay -Atc \
  "SELECT e.event_type,d.state,count(*),max(d.attempts) FROM delivery d JOIN event e ON d.event_id=e.id GROUP BY e.event_type,d.state"
docker compose -p webhook-relay-bench stop
```

## Application tests

Both runs used `scripts/test.sh` on the hardware above. The second pass built from an empty Maven output directory. Integration ran with Testcontainers, PostgreSQL 16, Redis 7, Kafka 3.9.1, the Python receiver, and the packaged Java worker.

| JUnit suite | First pass | Second pass |
| --- | ---: | ---: |
| Unit | 3 | 4 |
| PostgreSQL queue integration | 0 | 6 |
| End-to-end integration | 8 | 17 |
| **Total** | **11** | **27** |

Both measured runs passed with zero failures or skips. The Python and Node receiver signature examples also passed and are outside the JUnit count. Line and branch coverage were not measured.

## Failure behavior
- Sending 100 concurrent requests with the same key produced one event row and one delivery job.
- The receiver returned HTTP 500 three times. Attempt history showed each retry in its scheduled jitter band, no start before its scheduled retry time, and a terminal dead-letter state.
- Killing the worker after the receiver recorded an effect produced two requests with the same delivery ID, one deduplicated request, and one effect. The replacement worker recorded success.
- A forced PostgreSQL failure held back the Kafka consumer offset. After recovery it advanced, and a later record with the same key reused the accepted event.
- The optional Compose Kafka profile delivered one broker-published event with one receiver request and a succeeded job.
- The final kind run recorded success for all 48 jobs and zero duplicate receiver requests. The external queue metric increased worker replicas from one to five.
- Helm lint and Kubernetes schema validation passed locally. Terraform formatting, TFLint, and validation passed with AWS provider 6.75.0. The GitHub Actions workflow passed actionlint locally.

AWS and VPS deployment, cloud failover, long-running throughput, and maximum capacity are not yet measured. [Commands and follow-up](NEXT_STEPS.md)
