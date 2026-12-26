-- A pipeline step that runs once for each element of a list has a job for each,
-- whose step is written id#N; fan is the id alone, and parallel the most of them
-- that run at once. A run can be cancelled. Only new columns: the release before
-- still runs on this database.
ALTER TABLE jobs
    ADD COLUMN fan           text,
    ADD COLUMN parallel      integer NOT NULL DEFAULT 0,
    ADD COLUMN fanned_run    boolean NOT NULL DEFAULT false,
    ADD COLUMN program_epoch bigint  NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN cancelled_at timestamptz;
CREATE INDEX jobs_fan ON jobs (run_id, fan) WHERE fan IS NOT NULL;

-- A worker of the release before cannot read a run with such a step, so it could
-- not record the success of any job of it. It is not given them: a claim of this
-- release says which it is by writing the epoch it makes into program_epoch.
CREATE FUNCTION jobs_need_program() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.program_epoch <> NEW.epoch THEN
        RETURN NULL;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER jobs_need_program BEFORE UPDATE ON jobs FOR EACH ROW
    WHEN (NEW.state = 'running' AND NEW.epoch <> OLD.epoch AND NEW.fanned_run)
    EXECUTE FUNCTION jobs_need_program();
