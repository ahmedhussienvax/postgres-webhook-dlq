import crypto from 'node:crypto'

function canonicalJson(jsonValue) {
  if (Array.isArray(jsonValue)) {
    return `[${jsonValue.map(canonicalJson).join(',')}]`
  }

  if (jsonValue !== null && typeof jsonValue === 'object') {
    const fields = Object.keys(jsonValue)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonicalJson(jsonValue[key])}`)
    return `{${fields.join(',')}}`
  }

  return JSON.stringify(jsonValue)
}

function dedupeKey({ deliveryId, source, eventType, payload }) {
  if (deliveryId) return String(deliveryId)

  return crypto
    .createHash('sha256')
    .update(`${source}:${eventType}:${canonicalJson(payload)}`)
    .digest('hex')
}

/**
 * Persist a webhook before acknowledging it.
 *
 * Returns true for a new delivery and false when the database rejects a
 * duplicate at the unique-constraint boundary.
 */
export async function ingest(pool, { source, deliveryId, eventType, payload }) {
  const key = dedupeKey({ deliveryId, source, eventType, payload })
  const { rowCount } = await pool.query(
    `INSERT INTO webhook_events (source, event_type, dedupe_key, payload)
     VALUES ($1, $2, $3, $4)
     ON CONFLICT (source, dedupe_key) DO NOTHING`,
    [source, eventType, key, payload],
  )
  return rowCount === 1
}

function backoffMs(attemptNumber, { baseMs = 2000, capMs = 3600_000, random = Math.random } = {}) {
  const exponent = Math.max(attemptNumber - 1, 0)
  const upperBoundMs = Math.min(baseMs * 2 ** exponent, capMs)
  return Math.floor(random() * upperBoundMs)
}

async function inTransaction(client, operation) {
  await client.query('BEGIN')
  try {
    const transactionOutput = await operation()
    await client.query('COMMIT')
    return transactionOutput
  } catch (error) {
    await client.query('ROLLBACK')
    throw error
  }
}

async function claimBatch(client, batchSize) {
  const { rows } = await client.query(
    `WITH claimable AS (
       SELECT id
         FROM webhook_events
        WHERE status = 'pending'
          AND next_attempt_at <= now()
        ORDER BY next_attempt_at, id
        LIMIT $1
        FOR UPDATE SKIP LOCKED
     )
     UPDATE webhook_events AS event
        SET status = 'processing', processing_started_at = now()
       FROM claimable
      WHERE event.id = claimable.id
      RETURNING event.id, event.source, event.event_type, event.payload, event.attempts`,
    [batchSize],
  )
  return rows
}

async function markSuccess(client, event, startedAt) {
  await client.query(
    `UPDATE webhook_events
        SET status = 'done', attempts = attempts + 1, completed_at = now(), processing_started_at = NULL,
            last_error = NULL
      WHERE id = $1`,
    [event.id],
  )
  await client.query(
    `INSERT INTO webhook_event_attempts
       (event_id, attempt_no, started_at, finished_at, succeeded)
     VALUES ($1, $2, $3, now(), true)`,
    [event.id, event.attempts + 1, startedAt],
  )
}

async function markFailure(client, failure) {
  const { event, startedAt, error, maxAttempts, backoffOptions } = failure
  const attemptNumber = event.attempts + 1
  const isDead = attemptNumber >= maxAttempts
  const errorText = error?.stack || String(error)
  const retryDelayMs = isDead ? 0 : backoffMs(attemptNumber, backoffOptions)

  await client.query(
    `UPDATE webhook_events
        SET status = $2::webhook_status, attempts = $3, last_error = $4,
            next_attempt_at = now() + ($5::double precision * interval '1 millisecond'),
            completed_at = CASE WHEN $2::webhook_status = 'dead'::webhook_status THEN now() ELSE NULL END,
            processing_started_at = NULL
      WHERE id = $1`,
    [event.id, isDead ? 'dead' : 'pending', attemptNumber, errorText.slice(0, 4000), retryDelayMs],
  )
  await client.query(
    `INSERT INTO webhook_event_attempts
       (event_id, attempt_no, started_at, finished_at, succeeded, error)
     VALUES ($1, $2, $3, now(), false, $4)`,
    [event.id, attemptNumber, startedAt, errorText.slice(0, 4000)],
  )
  return isDead
}

async function runHandler(client, event, options) {
  const { handlers, maxAttempts, backoffOptions } = options
  const startedAt = new Date()

  try {
    const handler = handlers[event.event_type]
    if (!handler) throw new Error(`No handler for event type: ${event.event_type}`)
    await handler(event.payload, event)
  } catch (error) {
    const isDead = await inTransaction(client, () => markFailure(client, {
      event, startedAt, error, maxAttempts, backoffOptions,
    }))
    return isDead ? 'dead' : 'retry'
  }

  await inTransaction(client, () => markSuccess(client, event, startedAt))
  return 'done'
}

/**
 * Claim and process one batch.
 *
 * Delivery is at least once: a worker can complete an external side effect and
 * die before recording success. Handlers must therefore be idempotent.
 */
function validateBatchOptions({ handlers, batchSize, maxAttempts, backoffOptions }) {
  if (!handlers || typeof handlers !== 'object' || Array.isArray(handlers)) {
    throw new TypeError('handlers must be an object keyed by event type')
  }
  if (!Number.isInteger(batchSize) || batchSize < 1) {
    throw new RangeError('batchSize must be a positive integer')
  }
  if (!Number.isInteger(maxAttempts) || maxAttempts < 1) {
    throw new RangeError('maxAttempts must be a positive integer')
  }
  if (backoffOptions === undefined) return
  if (backoffOptions === null || typeof backoffOptions !== 'object') {
    throw new TypeError('backoff must be an object')
  }
  if (backoffOptions.baseMs !== undefined && !(backoffOptions.baseMs > 0)) {
    throw new RangeError('backoff.baseMs must be greater than zero')
  }
  if (backoffOptions.capMs !== undefined && !(backoffOptions.capMs > 0)) {
    throw new RangeError('backoff.capMs must be greater than zero')
  }
  if (backoffOptions.random !== undefined && typeof backoffOptions.random !== 'function') {
    throw new TypeError('backoff.random must be a function')
  }
}

export async function processBatch(pool, options = {}) {
  const { handlers, batchSize = 20, maxAttempts = 6, backoff: backoffOptions } = options
  validateBatchOptions({ handlers, batchSize, maxAttempts, backoffOptions })
  const client = await pool.connect()

  try {
    const events = await inTransaction(client, () => claimBatch(client, batchSize))
    let done = 0
    let dead = 0

    for (const event of events) {
      const outcome = await runHandler(client, event, { handlers, maxAttempts, backoffOptions })
      if (outcome === 'done') done += 1
      if (outcome === 'dead') dead += 1
    }

    return { claimed: events.length, done, dead }
  } finally {
    client.release()
  }
}

/** Requeue rows whose worker died after claiming them. */
export async function reapStuck(pool, { olderThanMinutes = 15 } = {}) {
  if (!(Number.isFinite(olderThanMinutes) && olderThanMinutes > 0)) {
    throw new RangeError('olderThanMinutes must be greater than zero')
  }
  const { rowCount } = await pool.query(
    `UPDATE webhook_events
        SET status = 'pending', next_attempt_at = now(), processing_started_at = NULL
      WHERE status = 'processing'
        AND processing_started_at < now() - make_interval(mins => $1)`,
    [olderThanMinutes],
  )
  return rowCount
}

/** Start a polling worker and return a function that requests a clean stop. */
export function runWorker(pool, options = {}) {
  const { idleMs = 1000, ...batchOptions } = options
  let stopped = false

  const loop = async () => {
    while (!stopped) {
      try {
        const { claimed } = await processBatch(pool, batchOptions)
        if (claimed === 0) await new Promise((resolve) => setTimeout(resolve, idleMs))
      } catch (error) {
        console.error('[dlq] worker error:', error)
        await new Promise((resolve) => setTimeout(resolve, 5000))
      }
    }
  }

  void loop()
  return () => {
    stopped = true
  }
}
