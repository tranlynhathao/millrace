package store

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/tranlynhathao/millrace/internal/jobs"
)

// A job can be claimed when it is queued and its wait after a failure is over,
// or when it is running and its lease ran out, its worker having died.
const claimable = `((j.state = 'queued' AND j.available_at <= now()) OR (j.state = 'running' AND j.lease_until < now()))`

// inTurn lets a job that uses a workspace start only when it is the oldest of
// its workspace that is not done, and no worker holds another. So the jobs of a
// workspace run one at a time, in the order they were accepted.
const inTurn = `(j.workspace IS NULL OR NOT EXISTS (SELECT 1 FROM jobs w
	WHERE w.project_id = j.project_id AND w.workspace = j.workspace AND w.id <> j.id AND w.state IN ('queued', 'running')
		AND ((w.created_at, w.id) < (j.created_at, j.id) OR (w.state = 'running' AND w.lease_until >= now()))))`

// inParts holds a part of a step back while as many parts of it run as the step
// allows at once.
const inParts = `(j.parallel = 0 OR j.parallel > (SELECT count(*) FROM jobs f
	WHERE f.run_id = j.run_id AND f.fan = j.fan AND f.id <> j.id AND f.state = 'running' AND f.lease_until >= now()))`

// fairest picks the job of a tool that a free worker should take. Projects take
// turns: the one with the fewest jobs of the tool running comes first, then the
// one that has waited longest for a turn, and within a project the oldest job.
// A project or key at its limit of running jobs is passed over. A job whose
// lease ran out has no worker, so it takes no place.
const fairest = `
	SELECT c.id FROM projects p
	CROSS JOIN LATERAL (
		SELECT j.id, j.created_at FROM jobs j JOIN api_keys k ON k.id = j.owner
		WHERE j.tool = $1 AND j.project_id = p.id AND j.state IN ('queued', 'running') AND ` + claimable + `
			AND j.needs_revision <= $2 AND ` + inTurn + ` AND ` + inParts + `
			AND (k.running_jobs = 0 OR k.running_jobs > (SELECT count(*) FROM jobs r
				WHERE r.project_id = p.id AND r.owner = k.id AND r.state = 'running' AND r.lease_until >= now()))
		ORDER BY j.created_at, j.id LIMIT 1) c
	LEFT JOIN turns t ON t.project_id = p.id AND t.tool = $1
	WHERE p.running_jobs = 0 OR p.running_jobs > (SELECT count(*) FROM jobs r
		WHERE r.project_id = p.id AND r.state = 'running' AND r.lease_until >= now())
	ORDER BY (SELECT count(*) FROM jobs r
			WHERE r.project_id = p.id AND r.tool = $1 AND r.state = 'running' AND r.lease_until >= now()),
		t.served_at NULLS FIRST, c.created_at, c.id
	LIMIT 1`

// Next gives worker, which runs the given revision of the tool, the job of that
// tool whose turn it is. When there is none to take, claimed is false and wait
// says when to look again; a wait of zero means that no job of the tool is
// waiting or running at all.
func (s *Store) Next(ctx context.Context, tool, worker string, revision int,
	lease time.Duration) (job jobs.Job, claimed bool, wait time.Duration, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// One claim of a tool at a time, so that two workers cannot both give
		// the same project its turn or take a key's last place.
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended('millrace.claim.' || $1, 0))", tool); err != nil {
			return err
		}
		var id uuid.UUID
		err := tx.QueryRow(ctx, fairest, tool, revision).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			var open int
			var seconds float64
			if err := tx.QueryRow(ctx, `SELECT count(*), coalesce(extract(epoch FROM
					min(CASE state WHEN 'running' THEN lease_until ELSE available_at END) - now()), 0)::float8
				FROM jobs WHERE tool = $1 AND state IN ('queued', 'running')`, tool).Scan(&open, &seconds); err != nil {
				return err
			}
			if open > 0 {
				// Held back by a lease, a pause after a failure, or a limit.
				if wait = time.Duration(seconds * float64(time.Second)); wait <= 0 {
					wait = time.Second
				} else {
					wait += 50 * time.Millisecond
				}
			}
			return nil
		}
		if err != nil {
			return err
		}
		job, claimed, err = claim(ctx, tx, id, worker, revision, lease)
		if err != nil || !claimed {
			wait = time.Second // another tool's claim took the project's last place
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO turns (project_id, tool, served_at) VALUES ($1, $2, clock_timestamp())
			ON CONFLICT (project_id, tool) DO UPDATE SET served_at = excluded.served_at`, job.Project, tool)
		return err
	})
	if err != nil {
		return jobs.Job{}, false, 0, err
	}
	return job, claimed, wait, nil
}

// Claim is Next for one particular job: it makes worker its owner if nothing
// stands in the way, whoever's turn it is.
func (s *Store) Claim(ctx context.Context, id uuid.UUID, worker string, revision int,
	lease time.Duration) (job jobs.Job, claimed bool, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		job, claimed, err = claim(ctx, tx, id, worker, revision, lease)
		return err
	})
	if err != nil || claimed {
		return job, claimed, err
	}
	job, err = s.Job(ctx, id)
	return job, false, err
}

func claim(ctx context.Context, tx pgx.Tx, id uuid.UUID, worker string, revision int,
	lease time.Duration) (jobs.Job, bool, error) {
	full, err := busy(ctx, tx, id)
	if err != nil || full {
		return jobs.Job{}, false, err
	}
	var free bool
	err = tx.QueryRow(ctx, "SELECT "+inTurn+" FROM jobs j WHERE j.id = $1", id).Scan(&free)
	if errors.Is(err, pgx.ErrNoRows) {
		err, free = nil, true // the claim will say that there is no such job
	}
	if err != nil || !free {
		return jobs.Job{}, false, err
	}
	job, err := scanJob(tx.QueryRow(ctx, `
		UPDATE jobs AS j SET state = 'running', attempts = attempts + 1, epoch = epoch + 1, program_epoch = epoch + 1,
			worker = $2,
			tool_revision = $4, lease_until = now() + $3 * interval '1 millisecond', started_at = coalesce(started_at, now()),
			error_kind = NULL, error = NULL
		WHERE id = $1 AND (state = 'queued' OR (state = 'running' AND lease_until < now()))
		RETURNING `+jobColumns, id, worker, lease.Milliseconds(), revision))
	if errors.Is(err, ErrNotFound) {
		return jobs.Job{}, false, nil
	}
	return job, err == nil, err
}

// busy reports whether the job must wait because of a limit on running jobs:
// of its project, of its key or of the parts of its step. Claims under a limit
// hold a lock, so two cannot both take the last place.
func busy(ctx context.Context, tx pgx.Tx, id uuid.UUID) (bool, error) {
	var project, owner uuid.UUID
	var run *uuid.UUID
	var fan string
	var ofProject, ofKey, ofStep int
	err := tx.QueryRow(ctx, `SELECT j.project_id, j.owner, p.running_jobs, k.running_jobs, j.run_id, coalesce(j.fan, ''), j.parallel
		FROM jobs j JOIN projects p ON p.id = j.project_id JOIN api_keys k ON k.id = j.owner WHERE j.id = $1`, id).
		Scan(&project, &owner, &ofProject, &ofKey, &run, &fan, &ofStep)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil // the claim will say that there is no such job
	}
	if err != nil {
		return false, err
	}
	if ofStep > 0 {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended('millrace.fan.' || $1::text || $2, 0))",
			run, fan); err != nil {
			return false, err
		}
		var running int
		err := tx.QueryRow(ctx, `SELECT count(*) FROM jobs
			WHERE run_id = $1 AND fan = $2 AND state = 'running' AND lease_until >= now() AND id <> $3`, run, fan, id).
			Scan(&running)
		if err != nil || running >= ofStep {
			return true, err
		}
	}
	if ofProject == 0 && ofKey == 0 {
		return false, nil
	}
	if _, err := tx.Exec(ctx, "SELECT 1 FROM projects WHERE id = $1 FOR NO KEY UPDATE", project); err != nil {
		return false, err
	}
	var runningProject, runningKey int
	// A job whose lease ran out has no worker, so it takes no place.
	err = tx.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE owner = $2) FROM jobs
		WHERE project_id = $1 AND state = 'running' AND lease_until >= now() AND id <> $3`, project, owner, id).
		Scan(&runningProject, &runningKey)
	return (ofProject > 0 && runningProject >= ofProject) || (ofKey > 0 && runningKey >= ofKey), err
}

// Waiting counts, for each tool, the jobs that need a message in the queue to
// be run: those queued or running whose first message has been published.
func (s *Store) Waiting(ctx context.Context) (map[string]int, error) {
	rows, err := s.pool.Query(ctx, `SELECT j.tool, count(*) FROM jobs j
		WHERE j.state IN ('queued', 'running')
			AND NOT EXISTS (SELECT 1 FROM outbox o WHERE o.job_id = j.id AND o.published_at IS NULL)
		GROUP BY j.tool`)
	if err != nil {
		return nil, err
	}
	out := map[string]int{}
	var tool string
	var n int
	_, err = pgx.ForEachRow(rows, []any{&tool, &n}, func() error {
		out[tool] = n
		return nil
	})
	return out, err
}

// Wait is what stands between a queued job and a worker.
type Wait struct {
	Pause                time.Duration // left of the wait after a failure
	KeyFull, ProjectFull bool          // a limit on running jobs is reached
	Idle                 bool          // no job of the tool that the project has is running
	Workspace            bool          // an earlier job of its workspace is not done
	Parts                bool          // as many parts of its step run as may
	Ahead                int           // older queued jobs of the tool in the project
}

// WaitOf says what a queued job waits for.
func (s *Store) WaitOf(ctx context.Context, id uuid.UUID) (Wait, error) {
	var w Wait
	var pause float64
	err := s.pool.QueryRow(ctx, `SELECT greatest(extract(epoch FROM j.available_at - now()), 0)::float8,
			k.running_jobs > 0 AND k.running_jobs <= (SELECT count(*) FROM jobs r
				WHERE r.project_id = j.project_id AND r.owner = k.id AND r.state = 'running' AND r.lease_until >= now()),
			p.running_jobs > 0 AND p.running_jobs <= (SELECT count(*) FROM jobs r
				WHERE r.project_id = j.project_id AND r.state = 'running' AND r.lease_until >= now()),
			NOT EXISTS (SELECT 1 FROM jobs r WHERE r.project_id = j.project_id AND r.tool = j.tool AND r.state = 'running'
				AND r.lease_until >= now()),
			(SELECT count(*) FROM jobs a WHERE a.tool = j.tool AND a.project_id = j.project_id AND a.state = 'queued'
				AND (a.created_at, a.id) < (j.created_at, j.id)),
			NOT `+inTurn+`, NOT `+inParts+`
		FROM jobs j JOIN api_keys k ON k.id = j.owner JOIN projects p ON p.id = j.project_id WHERE j.id = $1`, id).
		Scan(&pause, &w.KeyFull, &w.ProjectFull, &w.Idle, &w.Ahead, &w.Workspace, &w.Parts)
	w.Pause = time.Duration(pause * float64(time.Second))
	return w, err
}
