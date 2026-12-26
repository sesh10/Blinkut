# Event schemas (Redis Streams, field `body`, JSON)

Envelope, for every event:
`{"event_id":"evt_..","type":"..","key":"..","correlation_id":"req_..","occurred_at":"RFC3339","data":{}}`

| Stream | type | key | data | Consumers |
|---|---|---|---|---|
| inventory.events | stock.changed | store_id:product_id | store_id, product_id, available (int), version (int), reason (reserved, released, seeded) | catalog |
| order.events | order.pending_payment, order.paid, order.confirmed, order.cancelling, order.cancelled, order.refunding, order.refunded | order_id | order_id, status, reason, user_id (absent on webhook-driven transitions) | notifier |
| events.dlq | original body plus source `stream` | | | dlq-replay |

Delivery is at least once. `stock.changed` carries absolute state: consumers apply it only if `version` is newer, so duplicates and reordering are harmless.

## Payment webhook (inbound)
`{"event_id":"..","order_id":"ord_..","status":"succeeded|failed"}` with
`X-Signature: t=<unix>,v1=hex(HMAC-SHA256(secret,"<t>.<raw body>"))`, 5 minute tolerance.
