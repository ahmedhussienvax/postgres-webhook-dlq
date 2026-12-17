# postgres-webhook-dlq

A small PostgreSQL-backed dead-letter pattern for webhook ingestion, retry, and inspection.

It uses one database already present in many applications. It does not claim broker-level throughput, exactly-once delivery, or global ordering.

## What it guarantees

- A unique constraint suppresses duplicate deliveries that share the same sender ID.
- Webhook payloads are persisted before business processing begins.
- Concurrent workers claim disjoint rows with `FOR UPDATE SKIP LOCKED`.
- Failed attempts are retained with timestamps and error text.
- Retry delay uses capped exponential backoff with full jitter.
- Rows abandoned by a failed worker can be reclaimed using their claim timestamp.

Delivery is **at least once**, not exactly once. A worker can complete an external side effect and fail before recording success, so every handler must be idempotent.

## Requirements

- Node.js 20 or newer
- Docker with Compose
- npm

## Quick start

PowerShell:

```powershell
docker compose up -d
npm install
$env:DATABASE_URL = 'postgres://webhook_dlq:local_only_password@localhost:5433/webhook_dlq'
npm run db:init
npm test
```

Bash:

```bash
docker compose up -d
npm install
export DATABASE_URL='postgres://webhook_dlq:local_only_password@localhost:5433/webhook_dlq'
npm run db:init
npm test
```

Wait until `docker compose ps` reports PostgreSQL as healthy before running `db:init`. The initialization command targets a fresh scratch database and should be run once for that database.

## Processing model

```text
inbound webhook
      |
      v
INSERT ... ON CONFLICT DO NOTHING
      |
      +--> duplicate: acknowledge without reprocessing
      |
      v
webhook_events (pending)
      |
      v
worker claim: FOR UPDATE SKIP LOCKED
      |
      +--> handler succeeds: status=done + attempt record
      |
      +--> handler fails: status=pending + jittered retry
                              |
                              +--> attempt budget exhausted: status=dead
```

The HTTP endpoint should acknowledge only after `ingest` succeeds. Database errors intentionally propagate; return a non-2xx response and let the sender retry rather than acknowledging an event that was not stored.

## API example

The following assumes an existing `pg.Pool` and an Express route:

```js
import { ingest, runWorker } from './src/dlq.js'

app.post('/webhooks/orders', async (request, response, next) => {
  try {
    await ingest(pool, {
      source: 'commerce-provider',
      deliveryId: request.header('x-delivery-id'),
      eventType: request.body.event,
      payload: request.body,
    })
    response.sendStatus(200)
  } catch (error) {
    next(error)
  }
})

runWorker(pool, {
  handlers: {
    'order.created': async (payload) => {
      await createOrderIdempotently(payload)
    },
  },
  batchSize: 20,
  maxAttempts: 6,
})
```

`createOrderIdempotently` represents your own business operation. It must use its own idempotency boundary, such as a unique order ID, because queue-level deduplication cannot prevent replay after a worker crash.

If no sender delivery ID exists, pass `deliveryId: null`. The fallback hashes a canonical JSON representation of `source + eventType + payload`, so object key order does not change the fingerprint. A genuinely identical later event remains indistinguishable from a redelivery.

## Backoff

For attempt number `n`, the upper bound is:

```text
min(base * 2^(n - 1), cap)
```

A random delay is chosen from zero up to, but not including, that bound. Defaults are a two-second base and a one-hour cap.

| Attempt | Full-jitter range |
|---:|---:|
| 1 | 0–<2 seconds |
| 2 | 0–<4 seconds |
| 3 | 0–<8 seconds |
| 4 | 0–<16 seconds |
| 5 | 0–<32 seconds |
| 6 | 0–<64 seconds |

## Recovery and operations

Run `reapStuck` on a schedule to return claims older than your threshold to `pending`. It compares `processing_started_at`, not the original receipt time.

Dead letters remain queryable until an operator deliberately archives or deletes them. Example health, inspection, and replay queries are included in [`schema.sql`](./schema.sql).

## Limits

This is intentionally not a general task queue:

- no priority or fan-out model
- no global ordering guarantee
- no automatic archival or retention policy
- no benchmarked throughput claim
- no protection from non-idempotent handler side effects

Benchmark it against your own payload size, database, concurrency, retention, and latency requirements. Use a purpose-built broker or queue library when those requirements exceed this pattern.

## Provenance

This example was generalized from an owned e-commerce-to-messaging workflow. It is a reference pattern, not evidence of third-party client delivery, independent certification, or a published production benchmark.

## License

[MIT](./LICENSE)
