-- Projects take turns: which job runs next is decided when a worker is free,
-- not by the order the jobs were submitted in.
ALTER TABLE jobs
    -- A failed attempt waits this long before the next one.
    ADD COLUMN available_at timestamptz NOT NULL DEFAULT now(),
    -- Of the trace the job was submitted in.
    ADD COLUMN headers jsonb NOT NULL DEFAULT '{}';

-- When each project was last given a slot of a tool.
CREATE TABLE turns (
    project_id uuid NOT NULL REFERENCES projects (id),
    tool       text NOT NULL,
    served_at  timestamptz NOT NULL,
    PRIMARY KEY (project_id, tool)
);

CREATE INDEX jobs_waiting ON jobs (tool, project_id, created_at, id) WHERE state IN ('queued', 'running');
