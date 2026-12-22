-- IF NOT EXISTS: databases created before migrations were tracked have these.
CREATE TABLE IF NOT EXISTS endpoints (
    id         TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    target_url TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS events (
    id           TEXT PRIMARY KEY,
    endpoint_id  TEXT NOT NULL REFERENCES endpoints (id),
    headers      JSONB NOT NULL,
    raw_query    TEXT NOT NULL,
    -- BYTEA, not JSONB: senders sign the exact bytes.
    body         BYTEA NOT NULL,
    status       TEXT NOT NULL DEFAULT 'pending'
                 CHECK (status IN ('pending', 'delivering', 'delivered', 'failed')),
    attempts     INT NOT NULL DEFAULT 0,
    lease_until  TIMESTAMPTZ,
    last_status  INT,
    last_error   TEXT,
    received_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ
);

-- Partial index: stays small however much finished history piles up.
CREATE INDEX IF NOT EXISTS events_queue_idx ON events (received_at)
    WHERE status IN ('pending', 'delivering');
CREATE INDEX IF NOT EXISTS events_recent_idx ON events (received_at DESC);
