// Package store is the Postgres side of the service: API keys, jobs and the
// outbox. Every state change of a job is one conditional UPDATE, so two
// workers that both believe they own a job cannot both win.
package store

import (
	"context"
	"crypto/sha256"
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

	"github.com/tranlynhathao/millrace/internal/jobs"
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

// HashKey is how API keys are stored and looked up.
func HashKey(key string) []byte {
	sum := sha256.Sum256([]byte(key))
	return sum[:]
}

// EnsureKey registers a key if it is not registered yet, and returns its id.
func (s *Store) EnsureKey(ctx context.Context, name, key string) (uuid.UUID, error) {
	var id uuid.UUID
	err := s.pool.QueryRow(ctx, `
		INSERT INTO api_keys (id, name, key_hash) VALUES ($1, $2, $3)
		ON CONFLICT (key_hash) DO UPDATE SET name = api_keys.name
		RETURNING id`, uuid.New(), name, HashKey(key)).Scan(&id)
	return id, err
}

// Authenticate returns the id of an enabled key.
func (s *Store) Authenticate(ctx context.Context, key string) (uuid.UUID, error) {
	var id uuid.UUID
	err := s.pool.QueryRow(ctx, "SELECT id FROM api_keys WHERE key_hash = $1 AND disabled_at IS NULL", HashKey(key)).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, ErrNotFound
	}
	return id, err
}

// CreateJob stores a job and its queue message in one transaction. With an
// idempotency key that was used before for the same request, it returns the
// existing job and created=false.
func (s *Store) CreateJob(ctx context.Context, owner uuid.UUID, idemKey string, spec jobs.Spec, maxAttempts int,
	headers map[string]string) (job jobs.Job, created bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return job, false, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // a no-op after Commit

	var key *string
	if idemKey != "" {
		key = &idemKey
	}
	id := uuid.New()
	tag, err := tx.Exec(ctx, `
		INSERT INTO jobs (id, owner, idempotency_key, request_hash, class, version, mode, inputs, max_attempts)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (owner, idempotency_key) DO NOTHING`,
		id, owner, key, spec.Hash(), spec.Class(), spec.Version, string(spec.Mode), spec.Inputs, maxAttempts)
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
		job, err = s.getJob(ctx, tx, owner, id)
		return job, false, err
	}

	payload, _ := json.Marshal(jobs.Message{JobID: id}) // a Message always marshals
	hdrs, _ := json.Marshal(headers)
	if _, err := tx.Exec(ctx, "INSERT INTO outbox (job_id, subject, payload, headers) VALUES ($1, $2, $3, $4)",
		id, jobs.Subject(spec.Class()), payload, hdrs); err != nil {
		return job, false, err
	}
	if _, err := tx.Exec(ctx, "SELECT pg_notify('outbox', '')"); err != nil {
		return job, false, err
	}
	job, err = s.getJob(ctx, tx, owner, id)
	if err != nil {
		return job, false, err
	}
	return job, true, tx.Commit(ctx)
}

type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

const jobColumns = `id, owner, version, mode, inputs, class, state, attempts, max_attempts, epoch, coalesce(worker, ''),
	coalesce(result_key, ''), result, coalesce(error_kind, ''), coalesce(error, ''), created_at, started_at, finished_at,
	coalesce(greatest(0, extract(epoch FROM lease_until - now())), 0)::float8`

func scanJob(row pgx.Row) (jobs.Job, error) {
	var j jobs.Job
	var mode, state string
	var result []byte
	var leaseLeft float64
	err := row.Scan(&j.ID, &j.Owner, &j.Spec.Version, &mode, &j.Spec.Inputs, &j.Class, &state, &j.Attempts,
		&j.MaxAttempts, &j.Epoch, &j.Worker, &j.ResultKey, &result, &j.ErrorKind, &j.Error, &j.CreatedAt, &j.StartedAt,
		&j.FinishedAt, &leaseLeft)
	if errors.Is(err, pgx.ErrNoRows) {
		return j, ErrNotFound
	}
	j.Spec.Mode, j.State, j.Result = jobs.Mode(mode), jobs.State(state), result
	j.LeaseLeft = time.Duration(leaseLeft * float64(time.Second))
	return j, err
}

func (s *Store) getJob(ctx context.Context, q querier, owner, id uuid.UUID) (jobs.Job, error) {
	return scanJob(q.QueryRow(ctx, "SELECT "+jobColumns+" FROM jobs WHERE id = $1 AND owner = $2", id, owner))
}

// GetJob returns one of the owner's jobs.
func (s *Store) GetJob(ctx context.Context, owner, id uuid.UUID) (jobs.Job, error) {
	return s.getJob(ctx, s.pool, owner, id)
}

// Job returns any job, for workers.
func (s *Store) Job(ctx context.Context, id uuid.UUID) (jobs.Job, error) {
	return scanJob(s.pool.QueryRow(ctx, "SELECT "+jobColumns+" FROM jobs WHERE id = $1", id))
}

// Claim makes worker the owner of a queued job, or of a running job whose
// lease ran out (its worker died). It returns the job with its new attempt
// number, or claimed=false with the job as it is when someone else holds it
// or it is finished.
func (s *Store) Claim(ctx context.Context, id uuid.UUID, worker string, lease time.Duration) (job jobs.Job, claimed bool, err error) {
	job, err = scanJob(s.pool.QueryRow(ctx, `
		UPDATE jobs SET state = 'running', attempts = attempts + 1, epoch = epoch + 1, worker = $2,
			lease_until = now() + $3 * interval '1 millisecond', started_at = coalesce(started_at, now()),
			error_kind = NULL, error = NULL
		WHERE id = $1 AND (state = 'queued' OR (state = 'running' AND lease_until < now()))
		RETURNING `+jobColumns, id, worker, lease.Milliseconds()))
	if errors.Is(err, ErrNotFound) {
		job, err = s.Job(ctx, id)
		return job, false, err
	}
	return job, err == nil, err
}

// Extend renews the lease of the claim the worker holds. It returns false
// when the worker no longer holds it.
func (s *Store) Extend(ctx context.Context, id uuid.UUID, epoch int64, lease time.Duration) (bool, error) {
	tag, err := s.pool.Exec(ctx, `UPDATE jobs SET lease_until = now() + $3 * interval '1 millisecond'
		WHERE id = $1 AND epoch = $2 AND state = 'running'`, id, epoch, lease.Milliseconds())
	return tag.RowsAffected() == 1, err
}

// Succeed records the result of an attempt. Like every update below it is
// fenced by the claim's epoch: a worker whose lease was taken over cannot
// overwrite the new owner's outcome.
func (s *Store) Succeed(ctx context.Context, id uuid.UUID, epoch int64, resultKey string, result json.RawMessage) (bool, error) {
	return s.finish(ctx, `UPDATE jobs SET state = 'succeeded', result_key = $3, result = $4, finished_at = now(),
		lease_until = NULL WHERE id = $1 AND epoch = $2 AND state = 'running'`, id, epoch, resultKey, result)
}

// Fail ends an attempt that failed. A permanent failure (the request's fault)
// ends the job as failed. A transient one puts the job back in the queue, or
// ends it as dead once max_attempts attempts were made. It returns the state
// the job is left in.
func (s *Store) Fail(ctx context.Context, id uuid.UUID, epoch int64, permanent bool, kind, message string) (jobs.State, bool, error) {
	var state string
	err := s.pool.QueryRow(ctx, `
		UPDATE jobs SET
			state = CASE WHEN $3 THEN 'failed'::job_state
			             WHEN attempts >= max_attempts THEN 'dead'::job_state
			             ELSE 'queued'::job_state END,
			error_kind = $4, error = $5, lease_until = NULL, worker = NULL,
			finished_at = CASE WHEN $3 OR attempts >= max_attempts THEN now() END
		WHERE id = $1 AND epoch = $2 AND state = 'running'
		RETURNING state`, id, epoch, permanent, kind, message).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	return jobs.State(state), err == nil, err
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
	return s.finish(ctx, `UPDATE jobs SET state = 'dead', error_kind = 'too_many_attempts', error = $3,
		finished_at = now(), lease_until = NULL WHERE id = $1 AND epoch = $2 AND state = 'running'`, id, epoch, message)
}

func (s *Store) finish(ctx context.Context, sql string, args ...any) (bool, error) {
	tag, err := s.pool.Exec(ctx, sql, args...)
	return tag.RowsAffected() == 1, err
}

// OutboxMessage is one row waiting to be published.
type OutboxMessage struct {
	ID      int64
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
	rows, err := tx.Query(ctx, `SELECT id, job_id, subject, payload, headers FROM outbox
		WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return 0, err
	}
	var batch []OutboxMessage
	for rows.Next() {
		var m OutboxMessage
		var headers []byte
		if err := rows.Scan(&m.ID, &m.JobID, &m.Subject, &m.Payload, &headers); err != nil {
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
