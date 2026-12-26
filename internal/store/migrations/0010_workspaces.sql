-- A folder a tool keeps between a project's jobs. Each save makes a new object
-- and moves the row to it, in the transaction that records the job's success, so
-- a job that does not finish leaves the version before.
CREATE TABLE workspaces (
    project_id uuid        NOT NULL REFERENCES projects,
    name       text        NOT NULL,
    version    bigint      NOT NULL DEFAULT 0,
    object     text        NOT NULL DEFAULT '', -- of the newest version; '' before the first
    bytes      bigint      NOT NULL DEFAULT 0,
    files      jsonb       NOT NULL DEFAULT '[]',
    used_at    timestamptz NOT NULL DEFAULT now(),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (project_id, name)
);

ALTER TABLE projects ADD COLUMN workspace_bytes bigint NOT NULL DEFAULT 0; -- 0: the default

ALTER TABLE jobs ADD COLUMN workspace text,
    -- The oldest revision of the tool that knows what the job asks for.
    ADD COLUMN needs_revision int NOT NULL DEFAULT 0;

CREATE INDEX jobs_workspace ON jobs (project_id, workspace, created_at, id)
    WHERE workspace IS NOT NULL AND state IN ('queued', 'running');

-- A worker of a release before this table would claim such a job and run it
-- without its files. It is told that there is nothing to claim.
CREATE FUNCTION jobs_need_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.tool_revision < NEW.needs_revision THEN
        RETURN NULL;
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER jobs_need_revision BEFORE UPDATE ON jobs FOR EACH ROW
    WHEN (NEW.state = 'running' AND NEW.epoch <> OLD.epoch AND NEW.needs_revision > 0)
    EXECUTE FUNCTION jobs_need_revision();
