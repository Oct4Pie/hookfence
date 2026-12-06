"""Local receiver fixture with controllable failures and in-memory idempotency."""

import base64
import json
import threading
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

records = {}
lock = threading.Lock()


class Receiver(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def reply(self, status, value, body_delay=0, location=None, header_count=0):
        body = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        if location is not None:
            self.send_header("Location", location)
        for index in range(header_count):
            self.send_header(f"X-Fixture-{index}", "value")
        self.end_headers()
        if body_delay:
            time.sleep(body_delay)
        self.wfile.write(body)

    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/health":
            self.reply(200, {"ready": True})
        elif path.startswith("/stats/"):
            name = path.removeprefix("/stats/")
            with lock:
                stats = records.get(name, {})
                result = {
                    "requests": len(stats.get("arrivals", [])),
                    "sideEffects": len(stats.get("latencyMs", {})),
                    "duplicates": stats.get("duplicates", 0),
                    "latencyMs": list(stats.get("latencyMs", {}).values()),
                    "arrivals": list(stats.get("arrivals", [])),
                    "ids": list(stats.get("latencyMs", {})),
                    "captured": list(stats.get("captured", [])),
                }
            self.reply(200, result)
        else:
            self.reply(404, {})

    def do_POST(self):
        target = urlsplit(self.path)
        if not target.path.startswith("/hook/"):
            self.reply(404, {})
            return
        name = target.path.removeprefix("/hook/")
        options = parse_qs(target.query)
        status = int(options.get("status", [200])[0])
        first_hold = float(options.get("firstHold", [0])[0])
        every_hold = float(options.get("hold", [0])[0])
        delivery_id = self.headers["Webhook-Id"]
        raw_body = self.rfile.read(int(self.headers["Content-Length"]))
        event = json.loads(raw_body)
        now = time.time()
        with lock:
            stats = records.setdefault(
                name, {"latencyMs": {}, "duplicates": 0, "arrivals": []}
            )
            first = not stats["arrivals"]
            if first and "firstStatus" in options:
                status = int(options["firstStatus"][0])
            stats["arrivals"].append(now)
            if "capture" in options:
                stats.setdefault("captured", []).append(
                    {
                        "id": delivery_id,
                        "timestamp": self.headers["Webhook-Timestamp"],
                        "signature": self.headers["Webhook-Signature"],
                        "body": base64.b64encode(raw_body).decode("ascii"),
                    }
                )
            if 200 <= status < 300:
                if delivery_id in stats["latencyMs"]:
                    stats["duplicates"] += 1
                else:
                    created = datetime.fromisoformat(event["createdAt"]).timestamp()
                    stats["latencyMs"][delivery_id] = (now - created) * 1000
        hold = first_hold if first and first_hold else every_hold
        if hold:
            time.sleep(hold)
        try:
            location = "/hook/redirect-destination" if "redirect" in options else None
            self.reply(
                status,
                {},
                float(options.get("slowBody", [0])[0]),
                location,
                int(options.get("headers", [0])[0]),
            )
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, fmt, *args):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8090), Receiver).serve_forever()
