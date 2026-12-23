-- A job names a tool and carries its parameters; what tools there are is data too.
-- Workers register the manifest they run. Every revision is kept: a job says which one ran it.
CREATE TABLE tools (
    name          text NOT NULL,
    revision      integer NOT NULL,
    manifest      jsonb NOT NULL,
    registered_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (name, revision)
);

ALTER TABLE jobs RENAME COLUMN class TO tool;
ALTER TABLE jobs
    ADD COLUMN tool_revision integer,
    ADD COLUMN params jsonb,
    ADD COLUMN outputs jsonb; -- [{"name", "type", "bytes", "key"}]

-- Until now every job was a panorama.
UPDATE jobs SET tool = 'panorama', params = jsonb_build_object('mode', mode),
    outputs = CASE WHEN result_key IS NOT NULL THEN jsonb_build_array(jsonb_build_object(
        'name', 'panorama.jpg', 'type', 'image/jpeg', 'bytes', 0, 'key', result_key)) END;

ALTER TABLE jobs
    ALTER COLUMN params SET NOT NULL,
    DROP COLUMN version,
    DROP COLUMN mode,
    DROP COLUMN result_key;
