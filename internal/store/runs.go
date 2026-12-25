package store

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/pipeline"
	"github.com/tranlynhathao/millrace/internal/tool"
)

// ApplyPipeline makes a revision of a project's pipeline known. Doing it again
// changes nothing.
func (s *Store) ApplyPipeline(ctx context.Context, actor string, project uuid.UUID, p *pipeline.Pipeline) error {
	manifest, err := json.Marshal(p)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var same, added bool
		err := tx.QueryRow(ctx, `
			INSERT INTO pipelines (project_id, name, revision, manifest) VALUES ($1, $2, $3, $4)
			ON CONFLICT (project_id, name, revision) DO UPDATE SET created_at = pipelines.created_at
			RETURNING manifest = $4, xmax = 0`, project, p.Name, p.Revision, manifest).Scan(&same, &added)
		if err != nil {
			return err
		}
		if !same {
			return fmt.Errorf("%s revision %d: %w", p.Name, p.Revision, ErrRevisionChanged)
		}
		if !added {
			return nil
		}
		return audit(ctx, tx, project, actor, "pipeline.apply", p.Name, map[string]any{"revision": p.Revision})
	})
}

// Pipelines returns the newest revision of every pipeline of the project, or
// of the one named.
func (s *Store) Pipelines(ctx context.Context, project uuid.UUID, name string) ([]*pipeline.Pipeline, error) {
	rows, err := s.pool.Query(ctx, `SELECT DISTINCT ON (name) manifest FROM pipelines
		WHERE project_id = $1 AND $2 IN ('', name) ORDER BY name, revision DESC`, project, name)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*pipeline.Pipeline, error) {
		var manifest []byte
		if err := row.Scan(&manifest); err != nil {
			return nil, err
		}
		return pipeline.Parse(manifest)
	})
}

// Run is a pipeline being run.
type Run struct {
	ID         uuid.UUID       `json:"id"`
	Pipeline   string          `json:"pipeline"`
	Revision   int             `json:"revision"`
	Params     json.RawMessage `json:"params"`
	Inputs     []string        `json:"inputs"`
	State      jobs.State      `json:"state"` // running, succeeded or failed
	CreatedAt  time.Time       `json:"created_at"`
	FinishedAt *time.Time      `json:"finished_at,omitempty"`

	// Manifest is the pipeline as it was when the run began.
	Manifest *pipeline.Pipeline `json:"-"`
}

const runColumns = "id, pipeline, revision, params, inputs, state, created_at, finished_at, manifest"

func scanRun(row pgx.Row) (r Run, err error) {
	var state string
	var params, manifest []byte
	err = row.Scan(&r.ID, &r.Pipeline, &r.Revision, &params, &r.Inputs, &state, &r.CreatedAt, &r.FinishedAt, &manifest)
	if errors.Is(err, pgx.ErrNoRows) {
		return r, ErrNotFound
	}
	if err != nil {
		return r, err
	}
	r.Params, r.State = params, jobs.State(state)
	r.Manifest, err = pipeline.Parse(manifest)
	return r, err
}

// NewRun is what a client asks to have run. The caller has checked it against
// the pipeline and the tools.
type NewRun struct {
	Pipeline    *pipeline.Pipeline
	Params      json.RawMessage
	Inputs      []string
	MaxAttempts int // of a step that names none
	Headers     map[string]string
}

// CreateRun stores a run and the jobs of the steps that can start, in one
// transaction. An idempotency key works as it does for a job.
func (s *Store) CreateRun(ctx context.Context, who access.Principal, idemKey string, n NewRun) (run Run, created bool, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		run, created, err = insertRun(ctx, tx, who, Actor(who.Key), idemKey, n)
		return err
	})
	return run, created, err
}

// insertRun is CreateRun within a transaction.
func insertRun(ctx context.Context, tx pgx.Tx, who access.Principal, actor, idemKey string, n NewRun) (run Run, created bool, err error) {
	manifest, err := json.Marshal(n.Pipeline)
	if err != nil {
		return run, false, err
	}
	// Hashed by what was asked for, not by the revision that happens to be newest.
	request, err := json.Marshal([]any{n.Pipeline.Name, n.Params, n.Inputs})
	if err != nil {
		return run, false, err
	}
	hash := sha256.Sum256(request)
	headers, _ := json.Marshal(n.Headers)
	var key *string
	if idemKey != "" {
		key = &idemKey
	}
	id := uuid.New()
	tag, err := tx.Exec(ctx, `INSERT INTO runs
		(id, project_id, owner, idempotency_key, request_hash, pipeline, revision, manifest, params, inputs, headers, max_attempts)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) ON CONFLICT (owner, idempotency_key) DO NOTHING`,
		id, who.Project.ID, who.Key.ID, key, hash[:], n.Pipeline.Name, n.Pipeline.Revision, manifest, n.Params,
		n.Inputs, headers, n.MaxAttempts)
	if err != nil {
		return run, false, err
	}
	if tag.RowsAffected() == 0 {
		var before []byte
		if err := tx.QueryRow(ctx, "SELECT id, request_hash FROM runs WHERE owner = $1 AND idempotency_key = $2",
			who.Key.ID, idemKey).Scan(&id, &before); err != nil {
			return run, false, err
		}
		if string(before) != string(hash[:]) {
			return run, false, ErrIdempotencyMismatch
		}
	} else {
		created = true
		if err := advance(ctx, tx, id); err != nil {
			return run, false, err
		}
		// A run counts all its steps against the day's jobs when it starts.
		if err := withinDay(ctx, tx, who); err != nil {
			return run, false, err
		}
		if err := audit(ctx, tx, who.Project.ID, actor, "run.submit", id.String(),
			map[string]any{"pipeline": n.Pipeline.Name, "revision": n.Pipeline.Revision}); err != nil {
			return run, false, err
		}
	}
	run, err = scanRun(tx.QueryRow(ctx, "SELECT "+runColumns+" FROM runs WHERE id = $1", id))
	return run, created && err == nil, err
}

// GetRun returns one of the project's runs with the jobs of the steps that
// have started.
func (s *Store) GetRun(ctx context.Context, project, id uuid.UUID) (Run, []jobs.Job, error) {
	run, err := scanRun(s.pool.QueryRow(ctx, "SELECT "+runColumns+" FROM runs WHERE id = $1 AND project_id = $2", id, project))
	if err != nil {
		return run, nil, err
	}
	rows, err := s.pool.Query(ctx, "SELECT "+jobColumns+" FROM jobs WHERE run_id = $1 AND NOT superseded", id)
	if err != nil {
		return run, nil, err
	}
	steps, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (jobs.Job, error) { return scanJob(row) })
	return run, steps, err
}

// Runs returns a project's runs, newest first.
func (s *Store) Runs(ctx context.Context, project uuid.UUID, limit int) ([]Run, error) {
	rows, err := s.pool.Query(ctx, "SELECT "+runColumns+" FROM runs WHERE project_id = $1 ORDER BY created_at DESC, id LIMIT $2",
		project, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Run, error) { return scanRun(row) })
}

// ErrNotFailed means there is nothing to retry.
var ErrNotFailed = errors.New("only a failed run can be retried")

// RetryRun starts the failed steps of a run again. Steps that succeeded are
// not run again, and what waits for the failed ones follows. The jobs it makes
// count against the day's limits like any other.
func (s *Store) RetryRun(ctx context.Context, who access.Principal, id uuid.UUID) error {
	project, actor := who.Project.ID, Actor(who.Key)
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var state string
		var owner access.Key // the run's, whose jobs these are
		err := tx.QueryRow(ctx, `SELECT r.state, k.id, k.jobs_per_day FROM runs r JOIN api_keys k ON k.id = r.owner
			WHERE r.id = $1 AND r.project_id = $2 FOR UPDATE OF r`, id, project).Scan(&state, &owner.ID, &owner.Limits.JobsPerDay)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if state != "failed" {
			return ErrNotFailed
		}
		if _, err := tx.Exec(ctx, "UPDATE jobs SET superseded = true WHERE run_id = $1 AND state IN ('failed', 'dead')", id); err != nil {
			return err
		}
		// A step that was refused, or left too long, is asked about again.
		if _, err := tx.Exec(ctx, "DELETE FROM approvals WHERE run_id = $1 AND state IN ('rejected', 'expired')", id); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE runs SET state = 'running', finished_at = NULL WHERE id = $1", id); err != nil {
			return err
		}
		if err := audit(ctx, tx, project, actor, "run.retry", id.String(), nil); err != nil {
			return err
		}
		if err := advance(ctx, tx, id); err != nil {
			return err
		}
		return withinDay(ctx, tx, access.Principal{Project: who.Project, Key: owner})
	})
}

// advance creates the jobs of every step that can start now, and ends the run
// when nothing is left. It runs in the transaction that changed a step, so a
// process that dies cannot leave a finished step without its followers.
func advance(ctx context.Context, tx pgx.Tx, id uuid.UUID) error {
	var project, owner uuid.UUID
	var state, projectName, pipelineName string
	var manifest, params, headers []byte
	var inputs []string
	var maxAttempts int
	// The lock makes steps that end together take their turn: the second sees
	// what the first did.
	err := tx.QueryRow(ctx, `SELECT project_id, owner, state, manifest, params, inputs, headers, max_attempts, pipeline
		FROM runs WHERE id = $1 FOR UPDATE`, id).
		Scan(&project, &owner, &state, &manifest, &params, &inputs, &headers, &maxAttempts, &pipelineName)
	if err != nil || state != "running" {
		return err
	}
	if err := tx.QueryRow(ctx, "SELECT name FROM projects WHERE id = $1", project).Scan(&projectName); err != nil {
		return err
	}
	p, err := pipeline.Parse(manifest)
	if err != nil {
		return err
	}
	rows, err := tx.Query(ctx, "SELECT step, state::text, coalesce(outputs, '[]') FROM jobs WHERE run_id = $1 AND NOT superseded", id)
	if err != nil {
		return err
	}
	started, done, keys := map[string]bool{}, map[string]bool{}, map[string]string{}
	active, failed := 0, 0
	var step, was string
	var outputs []byte
	if _, err := pgx.ForEachRow(rows, []any{&step, &was, &outputs}, func() error {
		started[step] = true
		switch jobs.State(was) {
		case jobs.Succeeded:
			done[step] = true
			var made []jobs.Output
			if err := json.Unmarshal(outputs, &made); err != nil {
				return err
			}
			for _, o := range made {
				keys[step+"/"+o.Name] = o.Key
			}
		case jobs.Queued, jobs.Running:
			active++
		default:
			failed++
		}
		return nil
	}); err != nil {
		return err
	}

	rows, err = tx.Query(ctx, "SELECT step, state FROM approvals WHERE run_id = $1", id)
	if err != nil {
		return err
	}
	if _, err := pgx.ForEachRow(rows, []any{&step, &was}, func() error {
		started[step] = true
		switch was {
		case "approved":
			done[step] = true
		case "waiting":
			active++
		default:
			failed++
		}
		return nil
	}); err != nil {
		return err
	}

	for _, s := range p.Ready(done) {
		if started[s.ID] {
			continue
		}
		if a := s.Approve; a != nil {
			var deadline time.Time
			if err := tx.QueryRow(ctx, `INSERT INTO approvals (run_id, step, message, deadline)
				VALUES ($1, $2, $3, now() + $4 * interval '1 millisecond') RETURNING deadline`,
				id, s.ID, a.Message, a.Wait().Milliseconds()).Scan(&deadline); err != nil {
				return err
			}
			active++
			if err := emit(ctx, tx, project, "approval.waiting", map[string]any{"run": id, "pipeline": pipelineName,
				"step": s.ID, "message": a.Message, "deadline": deadline}); err != nil {
				return err
			}
			continue
		}
		files, broken := p.Files(s, inputs, func(step, file string) (string, bool) {
			key, ok := keys[step+"/"+file]
			return key, ok
		})
		var values json.RawMessage
		if broken == nil {
			values, broken = s.Values(params)
		}
		if broken == nil {
			var t *tool.Tool
			if t, broken = toolFor(ctx, tx, projectName, s.Tool); broken == nil {
				values, broken = t.CheckParams(values)
				if broken == nil {
					broken = t.CheckInputs(len(files))
				}
			}
		}
		attempts := maxAttempts
		if s.Attempts > 0 {
			attempts = s.Attempts
		}
		state, kind, message := jobs.Queued, "", ""
		if broken != nil { // the tools changed since the run began
			state, kind, message = jobs.Failed, "invalid_step", broken.Error()
			values, files = json.RawMessage("{}"), []string{}
			failed++
		} else {
			active++
		}
		if len(values) == 0 {
			values = json.RawMessage("{}")
		}
		job := uuid.New()
		spec := jobs.Spec{Tool: s.Tool, Params: values, Inputs: files}
		if _, err := tx.Exec(ctx, `INSERT INTO jobs (id, owner, project_id, request_hash, tool, params, inputs,
				max_attempts, run_id, step, timeout_ms, use_cache, state, error_kind, error, finished_at, headers)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13::job_state, nullif($14, ''), nullif($15, ''),
				CASE WHEN $13 = 'failed' THEN now() END, $16)`,
			job, owner, project, spec.Hash(), s.Tool, values, files, attempts, id, s.ID, s.Limit().Milliseconds(),
			s.Cached(), string(state), kind, message, headers); err != nil {
			return err
		}
		if broken != nil {
			continue
		}
		payload, _ := json.Marshal(jobs.Message{JobID: job})
		if _, err := tx.Exec(ctx, "INSERT INTO outbox (job_id, subject, payload, headers) VALUES ($1, $2, $3, $4)",
			job, jobs.Subject(s.Tool), payload, headers); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "SELECT pg_notify('outbox', '')"); err != nil {
			return err
		}
	}

	end := ""
	switch {
	case len(done) == len(p.Steps):
		end = "succeeded"
	case active == 0 && failed > 0: // the branches that could go on have
		end = "failed"
	}
	if end == "" {
		return nil
	}
	if _, err = tx.Exec(ctx, "UPDATE runs SET state = $2, finished_at = now() WHERE id = $1", id, end); err != nil {
		return err
	}
	return emit(ctx, tx, project, "run."+end, map[string]any{"run": id, "pipeline": pipelineName, "state": end})
}

// toolFor returns the newest revision of a tool the project may use.
func toolFor(ctx context.Context, q querier, project, name string) (*tool.Tool, error) {
	var manifest []byte
	err := q.QueryRow(ctx, "SELECT manifest FROM tools WHERE name = $1 ORDER BY revision DESC LIMIT 1", name).Scan(&manifest)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("there is no tool %q", name)
	}
	if err != nil {
		return nil, err
	}
	t, err := tool.Parse(manifest)
	if err != nil {
		return nil, err
	}
	if len(t.Projects) > 0 && !strings.Contains(" "+strings.Join(t.Projects, " ")+" ", " "+project+" ") {
		return nil, fmt.Errorf("there is no tool %q", name)
	}
	return t, nil
}

// CacheHit is an earlier job that did the same work.
type CacheHit struct {
	Job     uuid.UUID
	Result  json.RawMessage
	Outputs []jobs.Output
}

// Cached returns the newest job of the project that succeeded with this cache
// key, or ErrNotFound.
func (s *Store) Cached(ctx context.Context, project uuid.UUID, key []byte) (CacheHit, error) {
	var hit CacheHit
	var result, outputs []byte
	err := s.pool.QueryRow(ctx, `SELECT id, result, coalesce(outputs, '[]') FROM jobs
		WHERE project_id = $1 AND cache_key = $2 AND state = 'succeeded' AND cached_from IS NULL
		ORDER BY finished_at DESC LIMIT 1`, project, key).Scan(&hit.Job, &result, &outputs)
	if errors.Is(err, pgx.ErrNoRows) {
		return hit, ErrNotFound
	}
	if err != nil {
		return hit, err
	}
	hit.Result = result
	return hit, json.Unmarshal(outputs, &hit.Outputs)
}
