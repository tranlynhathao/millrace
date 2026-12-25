CREATE TABLE webhooks (
    id         uuid PRIMARY KEY,
    project_id uuid NOT NULL REFERENCES projects (id),
    url        text NOT NULL,
    events     text[] NOT NULL,
    -- Signing needs the secret itself, so unlike an API key it is kept as it is.
    secret     text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz
);
CREATE INDEX webhooks_project ON webhooks (project_id) WHERE deleted_at IS NULL;

CREATE TABLE deliveries (
    id           uuid PRIMARY KEY,
    webhook_id   uuid NOT NULL REFERENCES webhooks (id),
    event        text NOT NULL,
    data         jsonb NOT NULL,
    state        text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'delivered', 'failed')),
    attempts     integer NOT NULL DEFAULT 0,
    last_status  integer NOT NULL DEFAULT 0,
    last_error   text NOT NULL DEFAULT '',
    created_at   timestamptz NOT NULL DEFAULT now(),
    delivered_at timestamptz
);
CREATE INDEX deliveries_webhook ON deliveries (webhook_id, created_at DESC);

-- The outbox now carries deliveries too, which belong to no job.
ALTER TABLE outbox ALTER COLUMN job_id DROP NOT NULL, ADD COLUMN msg_id text;
