"""Verify a webhook before parsing its raw request body."""

import hashlib
import hmac
import re
import time

DELIVERY_ID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
SIGNATURE = re.compile(r"v1=[0-9a-f]{64}")
TIMESTAMP = re.compile(r"[0-9]{1,12}")


def verify(
    raw_body: bytes, headers: dict[str, str], secret: str, now: int | None = None
) -> bool:
    headers = {name.lower(): value for name, value in headers.items()}
    webhook_id = headers.get("webhook-id", "")
    timestamp = headers.get("webhook-timestamp", "")
    signature = headers.get("webhook-signature", "")
    if not (
        DELIVERY_ID.fullmatch(webhook_id)
        and TIMESTAMP.fullmatch(timestamp)
        and SIGNATURE.fullmatch(signature)
    ):
        return False
    if abs((int(time.time()) if now is None else now) - int(timestamp)) > 300:
        return False
    signed = f"{timestamp}.{webhook_id}.".encode() + raw_body
    expected = "v1=" + hmac.new(secret.encode(), signed, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature)
