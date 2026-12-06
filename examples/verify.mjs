import { createHmac, timingSafeEqual } from "node:crypto";

// Use the original Buffer. JSON.parse and JSON.stringify can change signed bytes.
export function verify(
  rawBody,
  headers,
  secret,
  now = Math.floor(Date.now() / 1000),
) {
  const id = headers["webhook-id"];
  const timestamp = headers["webhook-timestamp"];
  const signature = headers["webhook-signature"];
  if (
    typeof id !== "string" ||
    typeof timestamp !== "string" ||
    typeof signature !== "string" ||
    !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/u.test(id) ||
    id.length !== 36 ||
    !/^[0-9]{1,12}$/u.test(timestamp) ||
    /[^0-9]/u.test(timestamp) ||
    !/^v1=[0-9a-f]{64}$/u.test(signature) ||
    signature.length !== 67 ||
    Math.abs(now - Number(timestamp)) > 300
  ) {
    return false;
  }
  const expected = createHmac("sha256", secret)
    .update(`${timestamp}.${id}.`)
    .update(rawBody)
    .digest();
  return timingSafeEqual(expected, Buffer.from(signature.slice(3), "hex"));
}
