-- What a job's program wrote while it ran, and how far it says it is.
CREATE TABLE job_logs (
    job_id  uuid NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    id      bigint GENERATED ALWAYS AS IDENTITY,
    attempt int NOT NULL,
    at      timestamptz NOT NULL DEFAULT now(),
    line    text NOT NULL,
    PRIMARY KEY (job_id, id)
);

ALTER TABLE jobs ADD COLUMN progress smallint NOT NULL DEFAULT 0;
