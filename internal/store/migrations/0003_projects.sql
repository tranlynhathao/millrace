-- Projects keep tenants apart: every key belongs to one, and every job to the
-- project of the key that submitted it.
CREATE TABLE projects (
    id           uuid PRIMARY KEY,
    name         text NOT NULL UNIQUE,
    -- Limits; 0 is none.
    rate         double precision NOT NULL DEFAULT 0,
    running_jobs integer NOT NULL DEFAULT 0,
    jobs_per_day integer NOT NULL DEFAULT 0,
    created_at   timestamptz NOT NULL DEFAULT now()
);
INSERT INTO projects (id, name) VALUES ('00000000-0000-0000-0000-000000000001', 'default');

ALTER TABLE api_keys RENAME COLUMN disabled_at TO revoked_at;
ALTER TABLE api_keys
    ADD COLUMN project_id   uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000001' REFERENCES projects (id),
    ADD COLUMN prefix       text NOT NULL DEFAULT '',
    ADD COLUMN scopes       text[] NOT NULL DEFAULT '{submit,read,admin}', -- what keys could do until now
    ADD COLUMN rate         double precision NOT NULL DEFAULT 0,
    ADD COLUMN running_jobs integer NOT NULL DEFAULT 0,
    ADD COLUMN jobs_per_day integer NOT NULL DEFAULT 0,
    ADD COLUMN expires_at   timestamptz;
ALTER TABLE api_keys ALTER COLUMN project_id DROP DEFAULT, ALTER COLUMN scopes DROP DEFAULT;

ALTER TABLE jobs ADD COLUMN project_id uuid REFERENCES projects (id);
UPDATE jobs SET project_id = api_keys.project_id FROM api_keys WHERE api_keys.id = jobs.owner;
ALTER TABLE jobs ALTER COLUMN project_id SET NOT NULL;

CREATE INDEX jobs_project_created ON jobs (project_id, created_at DESC, id);
CREATE INDEX jobs_project_running ON jobs (project_id) WHERE state = 'running';

-- The audit log is only ever appended to: the database itself refuses to
-- change or remove a row, whatever the service asks.
CREATE TABLE audit_log (
    id         bigserial PRIMARY KEY,
    at         timestamptz NOT NULL DEFAULT now(),
    project_id uuid REFERENCES projects (id),
    actor      text NOT NULL,
    action     text NOT NULL,
    target     text NOT NULL DEFAULT '',
    detail     jsonb
);
CREATE INDEX audit_project ON audit_log (project_id, id DESC);

CREATE FUNCTION audit_is_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'the audit log is only appended to';
END $$;
CREATE TRIGGER audit_rows BEFORE UPDATE OR DELETE ON audit_log
    FOR EACH ROW EXECUTE FUNCTION audit_is_append_only();
CREATE TRIGGER audit_table BEFORE TRUNCATE ON audit_log
    FOR EACH STATEMENT EXECUTE FUNCTION audit_is_append_only();
