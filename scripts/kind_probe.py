"""Verify HTTP delivery and a worker scale-up driven by the external metric."""

import json
import subprocess
import sys
import time
import uuid
from urllib.request import Request, urlopen

api_port, receiver_port, cluster, namespace = sys.argv[1:]
api = f"http://127.0.0.1:{api_port}"
receiver = f"http://127.0.0.1:{receiver_port}"
kube = ["kubectl", "--context", f"kind-{cluster}", "--request-timeout=12s"]
run = uuid.uuid4().hex
event_type = f"smoke-{run}"


def request(url, payload=None, key=None):
    headers = {"Content-Type": "application/json", "X-API-Key": "kind-tenant"}
    if key:
        headers["Idempotency-Key"] = key
    body = json.dumps(payload).encode() if payload is not None else None
    with urlopen(Request(url, data=body, headers=headers), timeout=10) as response:
        return json.load(response)


def wait_for(predicate, seconds, message):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except (OSError, subprocess.SubprocessError):
            pass
        time.sleep(1)
    raise SystemExit(message)


def kubernetes(path):
    return json.loads(
        subprocess.check_output(
            [*kube, "get", "--raw", path], text=True, stderr=subprocess.PIPE, timeout=15
        )
    )


deployment = f"/apis/apps/v1/namespaces/{namespace}/deployments/relay-worker"
autoscaler = (
    f"/apis/autoscaling/v2/namespaces/{namespace}/horizontalpodautoscalers/relay-worker"
)


def metric_available():
    response = kubernetes(
        f"/apis/external.metrics.k8s.io/v1beta1/namespaces/{namespace}/relay_queue_depth"
        "?labelSelector=relay_instance%3Drelay"
    )
    return bool(response["items"])


def scaled_replicas():
    info = kubernetes(deployment)
    replicas = info["spec"]["replicas"]
    return replicas if replicas > baseline else None


wait_for(lambda: request(f"{api}/v3/api-docs"), 30, "API port forward failed")
wait_for(lambda: request(f"{receiver}/health"), 30, "Receiver port forward failed")
wait_for(metric_available, 70, "External queue-depth metric unavailable")
baseline = kubernetes(autoscaler)["spec"]["minReplicas"]
wait_for(
    lambda: kubernetes(deployment)["spec"]["replicas"] == baseline,
    165,
    "Workers did not return to the configured minimum before the test",
)
endpoint = request(
    f"{api}/endpoints",
    {
        "url": f"http://receiver:8090/hook/{run}?hold=1.2",
        "enabled": True,
        "ratePerSecond": 1000,
        "subscriptions": [event_type],
    },
)
for i in range(48):
    request(
        f"{api}/events",
        {"eventType": event_type, "payload": {"sequence": i}},
        f"{run}-{i}",
    )
replicas = wait_for(
    scaled_replicas, 55, "Worker replicas never increased under backlog"
)
endpoint_id = endpoint["endpoint"]["id"]
deliveries = f"{api}/deliveries?endpointId={endpoint_id}&state=SUCCEEDED&limit=100"
wait_for(
    lambda: len(request(deliveries)) == 48,
    100,
    "The relay did not record all 48 successes",
)
stats = request(f"{receiver}/stats/{run}")
if stats["sideEffects"] != 48 or stats["duplicates"] != 0:
    raise SystemExit(
        f"Unexpected receiver counts: {stats['sideEffects']} effects, {stats['duplicates']} duplicates"
    )
print(
    f"Delivered 48 events. Queue-depth HPA increased workers from {baseline} to {replicas}."
)
