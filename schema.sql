-- postgres-webhook-dlq schema
-- PostgreSQL 12+

CREATE TYPE webhook_status AS ENUM ('pending', 'processing', 'done', 'dead');

CREATE TABLE webhook_events (
    id                    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source                TEXT        NOT NULL,
    event_type            TEXT        NOT NULL,
    dedupe_key            TEXT        NOT NULL,
    payload               JSONB       NOT NULL,
    status                webhook_status NOT NULL DEFAULT 'pending',
    attempts              INT         NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    processing_started_at TIMESTAMPTZ,
    last_error            TEXT,
    received_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at          TIMESTAMPTZ,

    CONSTRAINT webhook_events_dedupe_uniq UNIQUE (source, dedupe_key)
);

CREATE INDEX webhook_events_claim_idx
    ON webhook_events (next_attempt_at, id)
    WHERE status = 'pending';

CREATE INDEX webhook_events_dead_idx
    ON webhook_events (source, completed_at)
    WHERE status = 'dead';

CREATE INDEX webhook_events_processing_idx
    ON webhook_events (processing_started_at)
    WHERE status = 'processing';

CREATE TABLE webhook_event_attempts (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id    BIGINT      NOT NULL REFERENCES webhook_events(id) ON DELETE CASCADE,
    attempt_no  INT         NOT NULL CHECK (attempt_no > 0),
    started_at  TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL,
    succeeded   BOOLEAN     NOT NULL,
    error       TEXT,

    CONSTRAINT webhook_event_attempts_number_uniq UNIQUE (event_id, attempt_no)
);

CREATE INDEX webhook_event_attempts_event_idx
    ON webhook_event_attempts (event_id, attempt_no);

-- Queue health:
-- SELECT status, count(*), max(attempts) FROM webhook_events GROUP BY status;

-- Dead letters from the last day:
-- SELECT source, event_type, attempts, last_error, completed_at
-- FROM webhook_events
-- WHERE status = 'dead' AND completed_at > now() - interval '1 day'
-- ORDER BY completed_at DESC;

-- Replay a dead letter after correcting the underlying failure:
-- UPDATE webhook_events
-- SET status = 'pending', attempts = 0, next_attempt_at = now(),
--     processing_started_at = NULL, last_error = NULL, completed_at = NULL
-- WHERE id = $1;
