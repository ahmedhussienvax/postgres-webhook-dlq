import assert from 'node:assert/strict'
import { test } from 'node:test'
import pg from 'pg'
import { ingest, processBatch, reapStuck } from '../src/dlq.js'

if (!process.env.DATABASE_URL) {
  throw new Error('DATABASE_URL is required. Follow the README quick start before running tests.')
}

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL })

async function resetDatabase() {
  await pool.query('TRUNCATE webhook_events, webhook_event_attempts RESTART IDENTITY CASCADE')
}

test.beforeEach(resetDatabase)

test('duplicate sender deliveries are suppressed at the database boundary', async () => {
  const event = {
    source: 'test', deliveryId: 'abc-123', eventType: 'order.created', payload: { id: 1 },
  }

  assert.equal(await ingest(pool, event), true)
  assert.equal(await ingest(pool, event), false)

  const { rows } = await pool.query('SELECT count(*)::int AS count FROM webhook_events')
  assert.equal(rows[0].count, 1)
})

test('fallback fingerprints ignore JSON object key order', async () => {
  const first = {
    source: 'test', deliveryId: null, eventType: 'order.created', payload: { id: 7, status: 'new' },
  }
  const reordered = {
    source: 'test', deliveryId: null, eventType: 'order.created', payload: { status: 'new', id: 7 },
  }

  assert.equal(await ingest(pool, first), true)
  assert.equal(await ingest(pool, reordered), false)
})

test('concurrent workers claim disjoint batches', async () => {
  for (let id = 1; id <= 10; id += 1) {
    await ingest(pool, {
      source: 'test', deliveryId: `order-${id}`, eventType: 'order.created', payload: { id },
    })
  }

  const handledIds = []
  const handlers = {
    'order.created': async (payload) => {
      handledIds.push(payload.id)
      await new Promise((resolve) => setTimeout(resolve, 5))
    },
  }

  const batches = await Promise.all([
    processBatch(pool, { handlers, batchSize: 5 }),
    processBatch(pool, { handlers, batchSize: 5 }),
  ])

  assert.equal(batches.reduce((sum, batch) => sum + batch.claimed, 0), 10)
  assert.equal(new Set(handledIds).size, 10)
})

test('invalid worker configuration is rejected before an event is claimed', async () => {
  await ingest(pool, { source: 'test', deliveryId: 'config-1', eventType: 'ping', payload: {} })

  await assert.rejects(
    () => processBatch(pool, { handlers: null }),
    /handlers must be an object/,
  )

  const { rows } = await pool.query(
    'SELECT status, processing_started_at FROM webhook_events',
  )
  assert.deepEqual(rows[0], { status: 'pending', processing_started_at: null })
})

test('a successful handler marks the event done and records its attempt', async () => {
  await ingest(pool, { source: 'test', deliveryId: 'ok-1', eventType: 'ping', payload: {} })

  const outcome = await processBatch(pool, { handlers: { ping: async () => {} } })

  assert.deepEqual(outcome, { claimed: 1, done: 1, dead: 0 })
  const { rows } = await pool.query(
    `SELECT event.status, event.attempts, attempt.succeeded
       FROM webhook_events AS event
       JOIN webhook_event_attempts AS attempt ON attempt.event_id = event.id`,
  )
  assert.deepEqual(rows[0], { status: 'done', attempts: 1, succeeded: true })
})

test('a failed handler uses full-jitter backoff and then becomes dead', async () => {
  await ingest(pool, { source: 'test', deliveryId: 'bad-1', eventType: 'boom', payload: {} })
  const handlers = { boom: async () => { throw new Error('downstream 503') } }
  const options = { handlers, maxAttempts: 2, backoff: { baseMs: 2000, random: () => 0.5 } }

  let outcome = await processBatch(pool, options)
  assert.deepEqual(outcome, { claimed: 1, done: 0, dead: 0 })

  let { rows } = await pool.query(
    `SELECT event.status, event.attempts, event.last_error,
            extract(epoch FROM (event.next_attempt_at - attempt.finished_at))::float AS retry_seconds
       FROM webhook_events AS event
       JOIN webhook_event_attempts AS attempt ON attempt.event_id = event.id`,
  )
  assert.equal(rows[0].status, 'pending')
  assert.equal(rows[0].attempts, 1)
  assert.match(rows[0].last_error, /downstream 503/)
  assert.equal(rows[0].retry_seconds, 1)

  await pool.query("UPDATE webhook_events SET next_attempt_at = now() WHERE dedupe_key = 'bad-1'")
  outcome = await processBatch(pool, options)
  assert.deepEqual(outcome, { claimed: 1, done: 0, dead: 1 })

  ;({ rows } = await pool.query(
    `SELECT event.status, count(attempt.id)::int AS attempt_count
       FROM webhook_events AS event
       JOIN webhook_event_attempts AS attempt ON attempt.event_id = event.id
      GROUP BY event.id`,
  ))
  assert.deepEqual(rows[0], { status: 'dead', attempt_count: 2 })
})

test('an unknown event type is recorded as a dead letter', async () => {
  await ingest(pool, {
    source: 'test', deliveryId: 'unknown-1', eventType: 'nobody.handles.this', payload: {},
  })

  await processBatch(pool, { handlers: {}, maxAttempts: 1 })

  const { rows } = await pool.query('SELECT status, last_error FROM webhook_events')
  assert.equal(rows[0].status, 'dead')
  assert.match(rows[0].last_error, /No handler/)
})

test('events scheduled in the future are not claimed early', async () => {
  await ingest(pool, { source: 'test', deliveryId: 'later-1', eventType: 'ping', payload: {} })
  await pool.query("UPDATE webhook_events SET next_attempt_at = now() + interval '1 hour'")

  const outcome = await processBatch(pool, { handlers: { ping: async () => {} } })
  assert.deepEqual(outcome, { claimed: 0, done: 0, dead: 0 })
})

test('the reaper uses claim age rather than original receipt age', async () => {
  await ingest(pool, { source: 'test', deliveryId: 'stuck-1', eventType: 'ping', payload: {} })
  await pool.query(
    `UPDATE webhook_events
        SET status = 'processing', received_at = now() - interval '1 hour',
            processing_started_at = now()`,
  )

  assert.equal(await reapStuck(pool, { olderThanMinutes: 15 }), 0)

  await pool.query(
    "UPDATE webhook_events SET processing_started_at = now() - interval '1 hour'",
  )
  assert.equal(await reapStuck(pool, { olderThanMinutes: 15 }), 1)

  const { rows } = await pool.query('SELECT status, processing_started_at FROM webhook_events')
  assert.deepEqual(rows[0], { status: 'pending', processing_started_at: null })
})

test.after(() => pool.end())
