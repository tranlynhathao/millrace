// Package store is the Postgres side of the service: projects and their keys,
// jobs, the outbox and the audit log. Every state change of a job is one conditional UPDATE, so two
// workers that both believe they own a job cannot both win.
package store

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/tool"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Store wraps a connection pool.
type Store struct {
	pool *pgxpool.Pool
}

// Errors the callers act on.
var (
	ErrNotFound = errors.New("not found")
	// ErrIdempotencyMismatch: the idempotency key was already used for a
	// different request.
	ErrIdempotencyMismatch = errors.New("idempotency key reused with a different request")
)

// Open connects and applies pending migrations.
func Open(ctx context.Context, url string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	s := &Store{pool: pool}
	if err := s.migrate(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return s, nil
}

// Close releases the pool.
func (s *Store) Close() { s.pool.Close() }

// Ping checks the database for readiness probes.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// Pool exposes the pool to the outbox listener.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// migrate applies the embedded migrations in name order, once each. An
// advisory lock keeps replicas that start together from racing.
func (s *Store) migrate(ctx context.Context) error {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	const lockID = 7_346_231 // any constant shared by every replica
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1)", lockID); err != nil {
		return fmt.Errorf("migration lock: %w", err)
	}
	defer conn.Exec(context.Background(), "SELECT pg_advisory_unlock($1)", lockID) //nolint:errcheck // released with the session anyway
	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return err
	}
	names, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		return err
	}
	sort.Strings(names)
	for _, name := range names {
		var done bool
		if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE name = $1)", name).Scan(&done); err != nil {
			return err
		}
		if done {
			continue
		}
		sql, err := migrations.ReadFile(name)
		if err != nil {
			return err
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, string(sql)); err != nil {
			tx.Rollback(ctx) //nolint:errcheck // the Exec error is the one to report
			return fmt.Errorf("migration %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, "INSERT INTO schema_migrations (name) VALUES ($1)", name); err != nil {
			tx.Rollback(ctx) //nolint:errcheck
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	return nil
}

// ErrRevisionChanged means a manifest changed without a new revision.
var ErrRevisionChanged = errors.New("this revision was registered with a different manifest: raise the revision")

// RegisterTool makes a tool known to clients. Doing it again changes nothing.
func (s *Store) RegisterTool(ctx context.Context, t *tool.Tool) error {
	manifest, err := json.Marshal(t)
	if err != nil {
		return err
	}
	var same bool
	err = s.pool.QueryRow(ctx, `
		INSERT INTO tools (name, revision, manifest) VALUES ($1, $2, $3)
		ON CONFLICT (name, revision) DO UPDATE SET registered_at = tools.registered_at
		RETURNING manifest = $3`, t.Name, t.Revision, manifest).Scan(&same)
	if err == nil && !same {
		err = fmt.Errorf("%s revision %d: %w", t.Name, t.Revision, ErrRevisionChanged)
	}
	return err
}

// Tools returns the newest revision of every tool the project may use, or of
// the one named.
func (s *Store) Tools(ctx context.Context, project, name string) ([]*tool.Tool, error) {
	// The newest revision says who may use a tool, so it is picked first.
	rows, err := s.pool.Query(ctx, `
		SELECT manifest FROM (SELECT DISTINCT ON (name) manifest FROM tools WHERE $1 IN ('', name)
			ORDER BY name, revision DESC) newest
		WHERE NOT manifest ? 'projects' OR manifest -> 'projects' ? $2`, name, project)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*tool.Tool, error) {
		var manifest []byte
		if err := row.Scan(&manifest); err != nil {
			return nil, err
		}
		return tool.Parse(manifest)
	})
}

// Limit errors of CreateJob.
var (
	ErrProjectLimit = errors.New("the project's jobs for the day are used up")
	ErrKeyLimit     = errors.New("this key's jobs for the day are used up")
)

// CreateJob stores a job and its queue message in one transaction. With an
// idempotency key that the API key used before for the same request, it
// returns the existing job and created=false.
func (s *Store) CreateJob(ctx context.Context, who access.Principal, idemKey string, spec jobs.Spec, maxAttempts int,
	headers map[string]string) (job jobs.Job, created bool, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		job, created, err = s.insertJob(ctx, tx, who, Actor(who.Key), idemKey, spec, maxAttempts, headers)
		return err
	})
	return job, created, err
}

// insertJob is CreateJob within a transaction. The actor is who the audit log
// says asked for it.
func (s *Store) insertJob(ctx context.Context, tx pgx.Tx, who access.Principal, actor, idemKey string, spec jobs.Spec,
	maxAttempts int, headers map[string]string) (job jobs.Job, created bool, err error) {
	var key *string
	if idemKey != "" {
		key = &idemKey
	}
	project, owner := who.Project.ID, who.Key.ID
	id := uuid.New()
	tag, err := tx.Exec(ctx, `
		INSERT INTO jobs (id, owner, project_id, idempotency_key, request_hash, tool, params, inputs, max_attempts, use_cache)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (owner, idempotency_key) DO NOTHING`,
		id, owner, project, key, spec.Hash(), spec.Tool, spec.Params, spec.Inputs, maxAttempts, spec.Cache)
	if err != nil {
		return job, false, err
	}
	if tag.RowsAffected() == 0 {
		// The key was used before: same request, same answer.
		var hash []byte
		if err := tx.QueryRow(ctx, "SELECT id, request_hash FROM jobs WHERE owner = $1 AND idempotency_key = $2",
			owner, idemKey).Scan(&id, &hash); err != nil {
			return job, false, err
		}
		if string(hash) != string(spec.Hash()) {
			return job, false, ErrIdempotencyMismatch
		}
		job, err = s.getJob(ctx, tx, project, id)
		return job, false, err
	}
	if err := withinDay(ctx, tx, who); err != nil {
		return job, false, err
	}

	payload, _ := json.Marshal(jobs.Message{JobID: id}) // a Message always marshals
	hdrs, _ := json.Marshal(headers)
	if _, err := tx.Exec(ctx, "INSERT INTO outbox (job_id, subject, payload, headers) VALUES ($1, $2, $3, $4)",
		id, jobs.Subject(spec.Tool), payload, hdrs); err != nil {
		return job, false, err
	}
	if _, err := tx.Exec(ctx, "SELECT pg_notify('outbox', '')"); err != nil {
		return job, false, err
	}
	if err := audit(ctx, tx, project, actor, "job.submit", id.String(), map[string]any{"tool": spec.Tool}); err != nil {
		return job, false, err
	}
	job, err = s.getJob(ctx, tx, project, id)
	return job, err == nil, err
}

// withinDay refuses what was just inserted when it makes too many jobs. The
// steps that running pipelines have yet to start count already. It reads the
// limits again under a lock on the project's row, so that requests which arrive
// together are counted one after the other.
func withinDay(ctx context.Context, tx pgx.Tx, who access.Principal) error {
	var most int
	if err := tx.QueryRow(ctx, "SELECT jobs_per_day FROM projects WHERE id = $1", who.Project.ID).Scan(&most); err != nil {
		return err
	}
	if most == 0 && who.Key.Limits.JobsPerDay == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, "SELECT 1 FROM projects WHERE id = $1 FOR NO KEY UPDATE", who.Project.ID); err != nil {
		return err
	}
	var ofProject, ofKey int
	if err := tx.QueryRow(ctx, `WITH counted AS (
			SELECT owner FROM jobs WHERE project_id = $1 AND created_at > now() - interval '24 hours'
			UNION ALL
			SELECT r.owner FROM runs r, generate_series(1, jsonb_array_length(r.manifest -> 'steps')
				- (SELECT count(*) FROM jobs j WHERE j.run_id = r.id AND NOT j.superseded))
			WHERE r.project_id = $1 AND r.state = 'running')
		SELECT count(*), count(*) FILTER (WHERE owner = $2) FROM counted`, who.Project.ID, who.Key.ID).
		Scan(&ofProject, &ofKey); err != nil {
		return err
	}
	switch {
	case most > 0 && ofProject > most:
		return ErrProjectLimit
	case who.Key.Limits.JobsPerDay > 0 && ofKey > who.Key.Limits.JobsPerDay:
		return ErrKeyLimit
	}
	return nil
}

type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

const jobColumns = `id, owner, project_id, tool, coalesce(tool_revision, 0), params, inputs, state, attempts, max_attempts, epoch,
	coalesce(worker, ''), result, coalesce(outputs, '[]'), coalesce(error_kind, ''), coalesce(error, ''), created_at, started_at, finished_at,
	coalesce(greatest(0, extract(epoch FROM lease_until - now())), 0)::float8,
	run_id, coalesce(step, ''), cached_from, timeout_ms, use_cache`

func scanJob(row pgx.Row) (jobs.Job, error) {
	var j jobs.Job
	var state string
	var params, result, outputs []byte
	var leaseLeft float64
	var timeout int64
	err := row.Scan(&j.ID, &j.Owner, &j.Project, &j.Tool, &j.Revision, &params, &j.Inputs, &state, &j.Attempts, &j.MaxAttempts,
		&j.Epoch, &j.Worker, &result, &outputs, &j.ErrorKind, &j.Error, &j.CreatedAt, &j.StartedAt, &j.FinishedAt,
		&leaseLeft, &j.Run, &j.Step, &j.CachedFrom, &timeout, &j.Cache)
	j.Timeout = time.Duration(timeout) * time.Millisecond
	if errors.Is(err, pgx.ErrNoRows) {
		return j, ErrNotFound
	}
	if err != nil {
		return j, err
	}
	j.Params, j.State, j.Result = params, jobs.State(state), result
	j.LeaseLeft = time.Duration(leaseLeft * float64(time.Second))
	return j, json.Unmarshal(outputs, &j.Outputs)
}

func (s *Store) getJob(ctx context.Context, q querier, project, id uuid.UUID) (jobs.Job, error) {
	return scanJob(q.QueryRow(ctx, "SELECT "+jobColumns+" FROM jobs WHERE id = $1 AND project_id = $2", id, project))
}

// GetJob returns one of the project's jobs.
func (s *Store) GetJob(ctx context.Context, project, id uuid.UUID) (jobs.Job, error) {
	return s.getJob(ctx, s.pool, project, id)
}

// ListJobs returns a project's jobs, newest first, those in the given state
// and of the given tool when they are named.
func (s *Store) ListJobs(ctx context.Context, project uuid.UUID, state, toolName string, limit int) ([]jobs.Job, error) {
	rows, err := s.pool.Query(ctx, "SELECT "+jobColumns+` FROM jobs WHERE project_id = $1
		AND ($2 = '' OR state::text = $2) AND ($3 = '' OR tool = $3) ORDER BY created_at DESC, id LIMIT $4`,
		project, state, toolName, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (jobs.Job, error) { return scanJob(row) })
}

// Job returns any job, for workers.
func (s *Store) Job(ctx context.Context, id uuid.UUID) (jobs.Job, error) {
	return scanJob(s.pool.QueryRow(ctx, "SELECT "+jobColumns+" FROM jobs WHERE id = $1", id))
}

// Claim makes worker, which runs the given revision of the tool, the owner of
// a queued job, or of a running job whose lease ran out (its worker died). It
// returns the job with its new attempt number, or claimed=false with the job as
// it is when someone else holds it, it is finished, or its project or key
// already runs as many jobs as it may.
func (s *Store) Claim(ctx context.Context, id uuid.UUID, worker string, revision int,
	lease time.Duration) (job jobs.Job, claimed bool, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		full, err := busy(ctx, tx, id)
		if err != nil || full {
			return err
		}
		job, err = scanJob(tx.QueryRow(ctx, `
			UPDATE jobs SET state = 'running', attempts = attempts + 1, epoch = epoch + 1, worker = $2,
				tool_revision = $4, lease_until = now() + $3 * interval '1 millisecond', started_at = coalesce(started_at, now()),
				error_kind = NULL, error = NULL
			WHERE id = $1 AND (state = 'queued' OR (state = 'running' AND lease_until < now()))
			RETURNING `+jobColumns, id, worker, lease.Milliseconds(), revision))
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		claimed = err == nil
		return err
	})
	if err != nil || claimed {
		return job, claimed, err
	}
	job, err = s.Job(ctx, id)
	return job, false, err
}

// busy reports whether the job must wait because of a limit on running jobs.
// Claims under a limit hold the project's row, so two cannot both take the
// last place.
func busy(ctx context.Context, tx pgx.Tx, id uuid.UUID) (bool, error) {
	var project, owner uuid.UUID
	var ofProject, ofKey int
	err := tx.QueryRow(ctx, `SELECT j.project_id, j.owner, p.running_jobs, k.running_jobs FROM jobs j
		JOIN projects p ON p.id = j.project_id JOIN api_keys k ON k.id = j.owner WHERE j.id = $1`, id).
		Scan(&project, &owner, &ofProject, &ofKey)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil // the claim will say that there is no such job
	}
	if err != nil || (ofProject == 0 && ofKey == 0) {
		return false, err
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

// Extend renews the lease of the claim the worker holds. It returns false
// when the worker no longer holds it.
func (s *Store) Extend(ctx context.Context, id uuid.UUID, epoch int64, lease time.Duration) (bool, error) {
	tag, err := s.pool.Exec(ctx, `UPDATE jobs SET lease_until = now() + $3 * interval '1 millisecond'
		WHERE id = $1 AND epoch = $2 AND state = 'running'`, id, epoch, lease.Milliseconds())
	return tag.RowsAffected() == 1, err
}

// Done is what a successful attempt leaves behind.
type Done struct {
	Result     json.RawMessage
	Outputs    []jobs.Output
	CacheKey   []byte     // nil when the result must not stand in for another run
	CachedFrom *uuid.UUID // the job the result was taken from
}

// Succeed records the result of an attempt. Like every update below it is
// fenced by the claim's epoch: a worker whose lease was taken over cannot
// overwrite the new owner's outcome. When the job is a step of a run, the
// steps that waited for it are created in the same transaction.
func (s *Store) Succeed(ctx context.Context, id uuid.UUID, epoch int64, done Done) (bool, error) {
	files, err := json.Marshal(done.Outputs)
	if err != nil {
		return false, err
	}
	_, ok, err := s.end(ctx, `UPDATE jobs SET state = 'succeeded', result = $3, outputs = $4, cache_key = $5,
		cached_from = $6, finished_at = now(), lease_until = NULL WHERE id = $1 AND epoch = $2 AND state = 'running'`, id, epoch, done.Result, files, done.CacheKey, done.CachedFrom)
	return ok, err
}

// end runs an update that may finish a job, then moves its run on or tells the
// project's webhooks, in the same transaction.
func (s *Store) end(ctx context.Context, sql string, args ...any) (state jobs.State, ok bool, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var to, toolName, kind, message string
		var id, project uuid.UUID
		var run *uuid.UUID
		err := tx.QueryRow(ctx, sql+" RETURNING state::text, run_id, id, project_id, tool, coalesce(error_kind, ''), coalesce(error, '')",
			args...).Scan(&to, &run, &id, &project, &toolName, &kind, &message)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		state, ok = jobs.State(to), true
		if !state.Terminal() {
			return nil
		}
		if run != nil {
			return advance(ctx, tx, *run)
		}
		event, data := "job.succeeded", map[string]any{"job": id, "tool": toolName, "state": state}
		if state != jobs.Succeeded {
			event, data["error_kind"], data["error"] = "job.failed", kind, message
		}
		return emit(ctx, tx, project, event, data)
	})
	if err != nil {
		return "", false, err
	}
	return state, ok, nil
}

// Fail ends an attempt that failed. A permanent failure (the request's fault)
// ends the job as failed. A transient one puts the job back in the queue, or
// ends it as dead once max_attempts attempts were made. It returns the state
// the job is left in.
func (s *Store) Fail(ctx context.Context, id uuid.UUID, epoch int64, permanent bool, kind, message string) (jobs.State, bool, error) {
	return s.end(ctx, `
		UPDATE jobs SET
			state = CASE WHEN $3 THEN 'failed'::job_state
			             WHEN attempts >= max_attempts THEN 'dead'::job_state
			             ELSE 'queued'::job_state END,
			error_kind = $4, error = $5, lease_until = NULL, worker = NULL,
			finished_at = CASE WHEN $3 OR attempts >= max_attempts THEN now() END
		WHERE id = $1 AND epoch = $2 AND state = 'running'`, id, epoch, permanent, kind, message)
}

// Release gives a job back to the queue without counting the attempt, for a
// worker that shuts down before finishing it.
func (s *Store) Release(ctx context.Context, id uuid.UUID, epoch int64) (bool, error) {
	return s.finish(ctx, `UPDATE jobs SET state = 'queued', attempts = attempts - 1, worker = NULL, lease_until = NULL
		WHERE id = $1 AND epoch = $2 AND state = 'running'`, id, epoch)
}

// Bury ends a job that was attempted too often, typically because each
// attempt killed its worker before it could report.
func (s *Store) Bury(ctx context.Context, id uuid.UUID, epoch int64, message string) (bool, error) {
	_, ok, err := s.end(ctx, `UPDATE jobs SET state = 'dead', error_kind = 'too_many_attempts', error = $3,
		finished_at = now(), lease_until = NULL WHERE id = $1 AND epoch = $2 AND state = 'running'`, id, epoch, message)
	return ok, err
}

func (s *Store) finish(ctx context.Context, sql string, args ...any) (bool, error) {
	tag, err := s.pool.Exec(ctx, sql, args...)
	return tag.RowsAffected() == 1, err
}

// OutboxMessage is one row waiting to be published.
type OutboxMessage struct {
	ID      int64
	MsgID   string // the same for every publication of the same message
	JobID   uuid.UUID
	Subject string
	Payload []byte
	Headers map[string]string
}

// PublishOutbox hands up to limit unpublished messages to publish, oldest
// first, and marks those it returns nil for as published. Rows are locked
// with SKIP LOCKED, so several relays can run at once without sending a
// message twice from the same snapshot; JetStream's deduplication by message
// id covers a relay that dies between publishing and committing.
func (s *Store) PublishOutbox(ctx context.Context, limit int, publish func(OutboxMessage) error) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	rows, err := tx.Query(ctx, `SELECT id, coalesce(msg_id, job_id::text), coalesce(job_id, '00000000-0000-0000-0000-000000000000'),
		subject, payload, headers FROM outbox
		WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return 0, err
	}
	var batch []OutboxMessage
	for rows.Next() {
		var m OutboxMessage
		var headers []byte
		if err := rows.Scan(&m.ID, &m.MsgID, &m.JobID, &m.Subject, &m.Payload, &headers); err != nil {
			rows.Close()
			return 0, err
		}
		_ = json.Unmarshal(headers, &m.Headers) // written by CreateJob as a JSON object
		batch = append(batch, m)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	var done []int64
	var times []time.Time // now() would be when this transaction began, before waiting for the queue
	var firstErr error
	for _, m := range batch {
		if err := publish(m); err != nil {
			firstErr = err
			break // keep order: later messages wait for this one
		}
		done, times = append(done, m.ID), append(times, time.Now())
	}
	if len(done) > 0 {
		if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = at
			FROM unnest($1::bigint[], $2::timestamptz[]) AS sent (id, at) WHERE outbox.id = sent.id`, done, times); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(done), firstErr
}

// OutboxBacklog is the number of unpublished messages and the age of the
// oldest, for metrics.
func (s *Store) OutboxBacklog(ctx context.Context) (count int64, oldest time.Duration, err error) {
	var age float64
	err = s.pool.QueryRow(ctx, `SELECT count(*), coalesce(extract(epoch FROM now() - min(created_at)), 0)
		FROM outbox WHERE published_at IS NULL`).Scan(&count, &age)
	return count, time.Duration(age * float64(time.Second)), err
}

// PruneOutbox deletes published rows older than age.
func (s *Store) PruneOutbox(ctx context.Context, age time.Duration) (int64, error) {
	tag, err := s.pool.Exec(ctx, "DELETE FROM outbox WHERE published_at < now() - $1 * interval '1 millisecond'",
		age.Milliseconds())
	return tag.RowsAffected(), err
}
