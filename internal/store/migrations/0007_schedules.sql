-- Jobs and pipeline runs that start by the clock.
CREATE TABLE schedules (
    id              uuid PRIMARY KEY,
    project_id      uuid NOT NULL REFERENCES projects (id),
    owner           uuid NOT NULL REFERENCES api_keys (id), -- the key its jobs are submitted as
    name            text NOT NULL,
    cron            text NOT NULL,
    timezone        text NOT NULL,
    tool            text,
    pipeline        text,
    params          jsonb NOT NULL,
    inputs          text[] NOT NULL,
    skip_if_running boolean NOT NULL DEFAULT false,
    paused          boolean NOT NULL DEFAULT false,
    next_at         timestamptz NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    deleted_at      timestamptz,
    CHECK ((tool IS NULL) <> (pipeline IS NULL))
);
CREATE UNIQUE INDEX schedules_name ON schedules (project_id, name) WHERE deleted_at IS NULL;
CREATE INDEX schedules_due ON schedules (next_at) WHERE deleted_at IS NULL AND NOT paused;

-- Every time a schedule was due. The key makes a second start for the same
-- moment impossible, whatever the replicas of the API do.
CREATE TABLE firings (
    schedule_id uuid NOT NULL REFERENCES schedules (id),
    due_at      timestamptz NOT NULL,
    at          timestamptz NOT NULL DEFAULT now(),
    missed      integer NOT NULL DEFAULT 0, -- earlier moments that this start stands for
    outcome     text NOT NULL CHECK (outcome IN ('started', 'skipped', 'failed')),
    job_id      uuid REFERENCES jobs (id),
    run_id      uuid REFERENCES runs (id),
    message     text NOT NULL DEFAULT '',
    PRIMARY KEY (schedule_id, due_at)
);
