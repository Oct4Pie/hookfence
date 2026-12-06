#!/usr/bin/env bash
set -euo pipefail
vector=f29fd41a013a8c80b6654cbd8607f81c62c20b5c2ac86477b82f9f5364d0b2da
python3 - "$vector" <<'PY'
import sys
from examples.verify import verify

now = 1700000000
headers = {"Webhook-Id": "84f829c3-32d7-46ac-9e75-72c65af5aa1a",
           "Webhook-Timestamp": str(now), "Webhook-Signature": f"v1={sys.argv[1]}"}
body = '{"text":"café"}'.encode()
assert verify(body, headers, "example-secret", now)
assert not verify(body, headers, "example-secret", now + 301)
assert not verify(body + b" ", headers, "example-secret", now)
PY
node --input-type=module - "$vector" <<'JS'
import assert from 'node:assert/strict';
import { verify } from './examples/verify.mjs';
const now = 1700000000;
const headers = {'webhook-id': '84f829c3-32d7-46ac-9e75-72c65af5aa1a',
                 'webhook-timestamp': String(now), 'webhook-signature': `v1=${process.argv[2]}`};
const body = Buffer.from('{"text":"café"}');
assert.equal(verify(body, headers, 'example-secret', now), true);
assert.equal(verify(body, headers, 'example-secret', now + 301), false);
assert.equal(verify(Buffer.concat([body, Buffer.from(' ')]), headers, 'example-secret', now), false);
JS
