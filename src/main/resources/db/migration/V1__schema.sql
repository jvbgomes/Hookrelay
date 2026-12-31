-- Registered webhook receivers. Each one has its own HMAC secret.
CREATE TABLE destinations (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name        text        NOT NULL,
    url         text        NOT NULL,
    secret      text        NOT NULL,
    event_types text[]      NOT NULL DEFAULT '{}', -- empty = receives every event type
    active      boolean     NOT NULL DEFAULT true,
    created_at  timestamptz NOT NULL,
    updated_at  timestamptz NOT NULL
);

-- Events accepted from the producer. idempotency_key makes ingestion safe to retry.
CREATE TABLE events (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key text        NOT NULL UNIQUE,
    request_hash    text        NOT NULL, -- SHA-256 of the request body
    type            text        NOT NULL,
    body            text        NOT NULL, -- exact bytes sent to destinations (signed)
    created_at      timestamptz NOT NULL
);

-- One row per (event, destination): this table is the queue.
CREATE TABLE deliveries (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id        uuid        NOT NULL REFERENCES events (id),
    destination_id  uuid        NOT NULL REFERENCES destinations (id),
    status          text        NOT NULL CHECK (status IN ('PENDING', 'IN_PROGRESS', 'SUCCEEDED', 'DEAD')),
    attempt_count   int         NOT NULL DEFAULT 0,
    replay_round    int         NOT NULL DEFAULT 0, -- incremented on each manual retry
    next_attempt_at timestamptz NOT NULL,
    lease_token     uuid,        -- fencing token of the worker holding the lease
    locked_until    timestamptz, -- lease expiry
    last_error      text,
    created_at      timestamptz NOT NULL,
    updated_at      timestamptz NOT NULL,
    UNIQUE (event_id, destination_id)
);

CREATE INDEX deliveries_due_idx ON deliveries (next_attempt_at) WHERE status = 'PENDING';
CREATE INDEX deliveries_lease_idx ON deliveries (locked_until) WHERE status = 'IN_PROGRESS';
CREATE INDEX deliveries_status_created_idx ON deliveries (status, created_at);

-- Every HTTP attempt (and every lost lease), kept forever for auditing.
CREATE TABLE delivery_attempts (
    id                    uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    seq                   bigint      GENERATED ALWAYS AS IDENTITY, -- insertion order, breaks started_at ties
    delivery_id           uuid        NOT NULL REFERENCES deliveries (id),
    attempt_number        int         NOT NULL,
    replay_round          int         NOT NULL,
    outcome               text        NOT NULL CHECK (outcome IN ('SUCCESS', 'RETRYABLE_FAILURE', 'PERMANENT_FAILURE', 'LEASE_EXPIRED')),
    status_code           int,
    error_message         text,
    response_body_snippet text,
    duration_ms           bigint      NOT NULL DEFAULT 0,
    stale                 boolean     NOT NULL DEFAULT false, -- result arrived after the lease was lost
    started_at            timestamptz NOT NULL,
    finished_at           timestamptz NOT NULL
);

CREATE INDEX delivery_attempts_delivery_idx ON delivery_attempts (delivery_id, started_at);
