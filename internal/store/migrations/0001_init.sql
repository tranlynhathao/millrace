-- API keys: only the SHA-256 of a key is stored.
CREATE TABLE api_keys (
    id          uuid PRIMARY KEY,
    name        text NOT NULL,
    key_hash    bytea NOT NULL UNIQUE,
    created_at  timestamptz NOT NULL DEFAULT now(),
    disabled_at timestamptz
);

CREATE TYPE job_state AS ENUM ('queued', 'running', 'succeeded', 'failed', 'dead');

CREATE TABLE jobs (
    id              uuid PRIMARY KEY,
    owner           uuid NOT NULL REFERENCES api_keys (id),
    idempotency_key text,
    request_hash    bytea NOT NULL,
    class           text NOT NULL,
    version         integer NOT NULL,
    mode            text NOT NULL,
    inputs          text[] NOT NULL,
    state           job_state NOT NULL DEFAULT 'queued',
    attempts        integer NOT NULL DEFAULT 0,
    max_attempts    integer NOT NULL,
    -- Fencing token: grows with every claim and never goes back, unlike attempts.
    epoch           bigint NOT NULL DEFAULT 0,
    worker          text,
    -- A running job belongs to the worker whose lease has not run out.
    lease_until     timestamptz,
    result_key      text,
    result          jsonb,
    error_kind      text,
    error           text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    started_at      timestamptz,
    finished_at     timestamptz,
    -- NULL keys never collide, so requests without a key are never deduplicated.
    UNIQUE (owner, idempotency_key)
);

CREATE INDEX jobs_owner_created ON jobs (owner, created_at DESC);
CREATE INDEX jobs_active ON jobs (state, created_at) WHERE state IN ('queued', 'running');

-- Transactional outbox: a job and its queue message are written in one
-- transaction, and the relay publishes what is not yet published.
CREATE TABLE outbox (
    id           bigserial PRIMARY KEY,
    job_id       uuid NOT NULL REFERENCES jobs (id),
    subject      text NOT NULL,
    payload      jsonb NOT NULL,
    headers      jsonb NOT NULL DEFAULT '{}',
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);

CREATE INDEX outbox_pending ON outbox (id) WHERE published_at IS NULL;
