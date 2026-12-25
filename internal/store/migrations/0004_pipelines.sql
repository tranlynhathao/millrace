-- A pipeline belongs to a project. Every revision is kept: a run says which one
-- it is of.
CREATE TABLE pipelines (
    project_id uuid NOT NULL REFERENCES projects (id),
    name       text NOT NULL,
    revision   integer NOT NULL,
    manifest   jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (project_id, name, revision)
);

CREATE TABLE runs (
    id              uuid PRIMARY KEY,
    project_id      uuid NOT NULL REFERENCES projects (id),
    owner           uuid NOT NULL REFERENCES api_keys (id),
    idempotency_key text,
    request_hash    bytea NOT NULL,
    pipeline        text NOT NULL,
    revision        integer NOT NULL,
    manifest        jsonb NOT NULL, -- as it was when the run began
    params          jsonb NOT NULL,
    inputs          text[] NOT NULL,
    headers         jsonb NOT NULL DEFAULT '{}',
    max_attempts    integer NOT NULL,
    state           text NOT NULL DEFAULT 'running' CHECK (state IN ('running', 'succeeded', 'failed')),
    created_at      timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz,
    UNIQUE (owner, idempotency_key)
);
CREATE INDEX runs_project_created ON runs (project_id, created_at DESC, id);

ALTER TABLE jobs
    ADD COLUMN run_id      uuid REFERENCES runs (id),
    ADD COLUMN step        text,
    -- Set on a failed step's job when the run is retried and another takes its place.
    ADD COLUMN superseded  boolean NOT NULL DEFAULT false,
    ADD COLUMN timeout_ms  bigint NOT NULL DEFAULT 0,
    ADD COLUMN use_cache   boolean NOT NULL DEFAULT false,
    -- Of the inputs' content, the parameters and the tool's revision.
    ADD COLUMN cache_key   bytea,
    ADD COLUMN cached_from uuid;

CREATE UNIQUE INDEX jobs_run_step ON jobs (run_id, step) WHERE NOT superseded;
CREATE INDEX jobs_cache ON jobs (project_id, cache_key, finished_at DESC)
    WHERE state = 'succeeded' AND cache_key IS NOT NULL AND cached_from IS NULL;
