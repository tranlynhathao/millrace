-- A step of a run that waits for a person. A row appears when the step can
-- start, and says what was decided, by which key, or that nobody did in time.
CREATE TABLE approvals (
    run_id     uuid        NOT NULL REFERENCES runs ON DELETE CASCADE,
    step       text        NOT NULL,
    message    text        NOT NULL,
    state      text        NOT NULL DEFAULT 'waiting' CHECK (state IN ('waiting', 'approved', 'rejected', 'expired')),
    deadline   timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    decided_by text,
    decided_at timestamptz,
    comment    text        NOT NULL DEFAULT '',
    PRIMARY KEY (run_id, step)
);

CREATE INDEX approvals_waiting ON approvals (deadline) WHERE state = 'waiting';
