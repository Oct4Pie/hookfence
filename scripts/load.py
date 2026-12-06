"""Paced, open-loop publish workload for the Compose stack."""

import argparse
import concurrent.futures
import json
import math
import sys
import time
import uuid
from urllib.request import Request, urlopen


def request(url, payload=None, key=None):
    headers = {"X-API-Key": "local-tenant-key", "Content-Type": "application/json"}
    if key is not None:
        headers["Idempotency-Key"] = key
    data = (
        json.dumps(payload, separators=(",", ":")).encode()
        if payload is not None
        else None
    )
    with urlopen(Request(url, data=data, headers=headers), timeout=10) as response:
        return json.load(response)


def quantiles(values):
    if not values:
        return {}
    ordered = sorted(values)
    return {
        f"p{pct}": round(ordered[math.ceil(len(ordered) * pct / 100) - 1], 2)
        for pct in (50, 95, 99)
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default="http://127.0.0.1:8080")
    parser.add_argument("--receiver", default="http://127.0.0.1:8090")
    parser.add_argument("--receiver-from-worker", default="http://receiver:8090")
    parser.add_argument("--rate", type=int, default=100)
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--clients", type=int, default=48)
    parser.add_argument("--drain-timeout", type=int, default=60)
    args = parser.parse_args()
    if min(args.rate, args.seconds, args.clients, args.drain_timeout) < 1:
        parser.error("rate, duration, client count and drain timeout must be positive")

    name = "load-" + uuid.uuid4().hex
    request(
        f"{args.api}/endpoints",
        {
            "url": f"{args.receiver_from_worker}/hook/{name}",
            "enabled": True,
            "ratePerSecond": 10000,
            "subscriptions": [name],
        },
    )
    planned = args.seconds * args.rate
    start = time.monotonic()

    def publish(index):
        request(
            f"{args.api}/events",
            {"eventType": name, "payload": {"index": index}},
            f"{name}-{index}",
        )
        return time.monotonic()

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.clients) as executor:
        pending = []
        for index in range(planned):
            remaining = start + index / args.rate - time.monotonic()
            if remaining > 0:
                time.sleep(remaining)
            pending.append(executor.submit(publish, index))
        success = []
        errors = []
        for future in concurrent.futures.as_completed(pending):
            try:
                success.append(future.result())
            except Exception as error:
                errors.append(type(error).__name__)

    publish_time = max(max(success, default=time.monotonic()) - start, args.seconds)
    deadline = time.monotonic() + args.drain_timeout
    while True:
        stats = request(f"{args.receiver}/stats/{name}")
        if stats["sideEffects"] >= len(success) or time.monotonic() >= deadline:
            break
        time.sleep(0.2)
    print(
        json.dumps(
            {
                "eventType": name,
                "offeredPerSecond": args.rate,
                "scheduledSeconds": args.seconds,
                "publishElapsedSeconds": round(publish_time, 3),
                "accepted": len(success),
                "acceptedPerSecond": round(len(success) / publish_time, 2),
                "acceptedInScheduledWindow": sum(
                    stamp < start + args.seconds for stamp in success
                ),
                "receiverRequests": stats["requests"],
                "receiverDeliveries": stats["sideEffects"],
                "receiverDuplicates": stats["duplicates"],
                "endToEndDeliveryMs": quantiles(stats["latencyMs"]),
                "publishErrors": len(errors),
                "errorExamples": errors[:10],
            },
            indent=2,
        )
    )
    return 0 if not errors and stats["sideEffects"] == planned else 1


if __name__ == "__main__":
    sys.exit(main())
