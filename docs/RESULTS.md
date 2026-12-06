# Local results

Measured on December 5, 2026 on Apple Silicon Mac17,7 with 18 CPU cores and 128 GiB RAM. Docker ran through Colima on ARM64 with 18 vCPUs and approximately 62.7 GiB assigned memory.

## Publish and delivery latency

The isolated Compose stack used one API process, one worker process with four worker slots, PostgreSQL 16, Redis 7, and a Python receiver returning HTTP 200. Each request sent a small JSON payload to one subscribed endpoint across the local Docker network. The open-loop publisher used up to 48 client threads and ran an 8-second warm-up at 50 events/sec, followed by two 30-second workloads. Publish throughput is successful API responses divided by the scheduled window or the time to the last successful response, whichever is longer. Delivery latency is PostgreSQL event creation to the receiver's first recorded receipt for each delivery ID. Percentiles use nearest rank.

| Offered events/sec | Accepted events/sec | Accepted and delivered | Receiver duplicate requests | p50 | p95 | p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 99.99 | 3,000 | 0 | 41.31 ms | 100.59 ms | 130.03 ms |
| 200 | 199.88 | 6,000 | 0 | 34.74 ms | 380.76 ms | 550.12 ms |

Both runs had zero API errors. PostgreSQL recorded every benchmark job as `SUCCEEDED` with one attempt. The higher offered rate saw a longer tail, even though its median was lower in this sample. The Docker stack was isolated by project on a shared machine. The measured runs did not overlap this repository’s test or image builds.

To reproduce, start the demo and copy the printed project name into `project`.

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

## Application tests

The application runner uses real PostgreSQL 16, Redis 7, Kafka 3.9.1, the Python receiver, and the packaged Java worker in Testcontainers.

| JUnit suite | Second pass | Third pass |
| --- | ---: | ---: |
| Unit | 4 | 5 |
| PostgreSQL queue integration | 6 | 6 |
| End-to-end integration | 17 | 23 |
| **Total** | **27** | **34** |

Both the third-pass workspace run and the clean checkout under macOS’s temporary directory passed with zero failures or skips. The clean checkout used an alternate socket to the same Colima daemon after the default host socket stopped accepting connections. The Python and Node signature checks also passed and are outside the JUnit count. Line and branch coverage were not measured.

## Failure behavior
- Sending 100 concurrent requests with the same key produced one event row and one delivery job.
- The receiver returned HTTP 500 three times. Attempt history showed each retry in its scheduled jitter band, no start before its scheduled retry time, and a terminal dead-letter state.
- Killing the worker after the receiver recorded an effect produced two requests with the same delivery ID, one deduplicated request, and one effect. The replacement worker recorded success.
- A forced PostgreSQL failure held back the Kafka consumer offset. After recovery it advanced, and a later record with the same key reused the accepted event.
- The earlier Compose Kafka smoke run delivered one broker-published event with one receiver request and a succeeded job. The third-pass integration suite also sends LZ4 and Snappy records.
- The local kind smoke test recorded success for all 48 jobs and zero duplicate receiver requests. The external queue metric increased worker replicas from one to five. The rerun used a local startup wait for Kubernetes RBAC before kind removed the node taint.
- Helm lint and Kubernetes schema validation passed locally. Terraform formatting, TFLint, validation, and a mocked plan test for RDS TLS passed with AWS provider 6.75.0. The GitHub Actions workflow passed actionlint locally.

AWS and VPS deployment, cloud failover, long-running throughput, and maximum capacity are not yet measured. [Commands and follow-up](NEXT_STEPS.md)
